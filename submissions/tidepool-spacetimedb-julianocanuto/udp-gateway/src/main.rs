//! Tidepool UDP Gateway for SpacetimeDB 2.17.0.
//!
//! 100% of authoritative game state & simulation runs inside SpacetimeDB (`tidepool_stdb`).
//! This gateway handles:
//! - 16-port UDP transport (PORT..PORT+15, cookie handshake, reliable/unreliable lanes, GSO sendmmsg)
//! - 20 Hz tick batching into `step_tick(inputs)` and receiving `TickOutput` via `tick_output` event table
//! - Zero-alloc parallel spatial-grid visibility & AOI fan-out

mod fanout;
mod map;
mod module_bindings;
mod proto;
mod udp;
mod udp_wire;
mod wire_batch;

use crate::fanout::GatewayWorld;
use crate::map::TerrainMap;
use crate::module_bindings::{
    init_world, step_tick, DbConnection, TickOutput, TickOutputTableAccess,
};
use crate::udp::{NetEv, NetStats, Session};
use crate::wire_batch::{encode_close, encode_msg, encode_open};
use spacetimedb_sdk::{Compression, DbContext, EventTable};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const TICK: Duration = Duration::from_millis(50);

fn arg(name: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn now_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[derive(Default)]
struct Prof {
    ticks: u64,
    step_tick_us: u64,
    grid_us: u64,
    fanout_us: u64,
    total_us: u64,
    worst_us: u64,
    late: u64,
    bytes: u64,
}

fn main() {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let seed: u64 = arg("--seed")
        .or_else(|| std::env::var("HOTSPOT_SEED").ok())
        .or_else(|| std::env::var("FRENZY_SEED").ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let dev_cheats = std::env::var("DEV_CHEATS")
        .map(|v| v == "1")
        .unwrap_or(false);
    let prof_every_tick = std::env::var("GATEWAY_PROF")
        .map(|v| v == "1")
        .unwrap_or(false);
    let bind = arg("--bind").unwrap_or_else(|| "0.0.0.0".into());
    let port: u16 = arg("--port")
        .or_else(|| std::env::var("PORT").ok())
        .and_then(|s| s.parse().ok())
        .unwrap_or(7000);
    let nports: u16 = arg("--ports").and_then(|s| s.parse().ok()).unwrap_or(16);
    let workers: usize = arg("--workers")
        .and_then(|s| s.parse().ok())
        .unwrap_or(cores);
    let senders: usize = arg("--senders").and_then(|s| s.parse().ok()).unwrap_or(0);
    let terrain = arg("--terrain").unwrap_or_else(|| "terrain.txt".into());
    let stdb_uri = arg("--stdb-uri")
        .or_else(|| std::env::var("SPACETIMEDB_URI").ok())
        .unwrap_or_else(|| "http://127.0.0.1:3000".into());
    let stdb_db = arg("--stdb-db")
        .or_else(|| std::env::var("STDB_DB").ok())
        .unwrap_or_else(|| "tidepool".into());

    raise_fd_limit();
    rayon::ThreadPoolBuilder::new()
        .num_threads(workers)
        .thread_name(|i| format!("fan-{i}"))
        .build_global()
        .expect("rayon pool");

    let map = if terrain == "none" {
        TerrainMap::open()
    } else {
        match TerrainMap::load(&terrain) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("terrain map: {e}");
                std::process::exit(1);
            }
        }
    };
    match map.validate() {
        Ok(s) => eprintln!(
            "terrain: {terrain} ({} layers, {:.2}% blocked, valid)",
            s.layers,
            100.0 * s.blocked_share()
        ),
        Err(e) => {
            eprintln!(
                "terrain map {terrain} breaks the core map rules: {}",
                e.join("; ")
            );
            std::process::exit(1);
        }
    }

    // 1. Connect to SpacetimeDB with confirmed_reads = false and no compression on loopback.
    eprintln!("connecting to SpacetimeDB at {stdb_uri} (db={stdb_db})...");
    let (conn_tx, conn_rx) = mpsc::channel::<Result<(), String>>();
    let conn_tx_ok = conn_tx.clone();
    let conn_tx_err = conn_tx;
    let conn = DbConnection::builder()
        .with_uri(&stdb_uri)
        .with_database_name(&stdb_db)
        .with_compression(Compression::None)
        .with_confirmed_reads(false)
        .on_connect(move |_conn, _ident, _token| {
            let _ = conn_tx_ok.send(Ok(()));
        })
        .on_connect_error(move |_ctx, err| {
            let _ = conn_tx_err.send(Err(format!("{err:?}")));
        })
        .on_disconnect(|_ctx, err| {
            if let Some(e) = err {
                eprintln!("udp-gateway: disconnected from SpacetimeDB: {e:?}");
            }
        })
        .build()
        .expect("failed to build SpacetimeDB connection");
    let _stdb_thread = conn.run_threaded();

    match conn_rx.recv_timeout(Duration::from_secs(15)) {
        Ok(Ok(())) => eprintln!("connected to SpacetimeDB"),
        Ok(Err(e)) => {
            eprintln!("SpacetimeDB connect error: {e}");
            std::process::exit(1);
        }
        Err(_) => {
            eprintln!("timed out connecting to SpacetimeDB at {stdb_uri}");
            std::process::exit(1);
        }
    }

    // 2. Register tick_output event callback and subscribe ONLY to tick_output.
    let (tick_tx, tick_rx) = mpsc::channel::<TickOutput>();
    conn.db
        .tick_output()
        .on_insert(move |_ctx, row: &TickOutput| {
            let _ = tick_tx.send(row.clone());
        });

    let (sub_tx, sub_rx) = mpsc::channel::<Result<(), String>>();
    let sub_tx_ok = sub_tx.clone();
    let sub_tx_err = sub_tx;
    conn.subscription_builder()
        .on_applied(move |_ctx| {
            let _ = sub_tx_ok.send(Ok(()));
        })
        .on_error(move |_ctx, err| {
            let _ = sub_tx_err.send(Err(format!("{err:?}")));
        })
        .subscribe(["SELECT * FROM tick_output"]);

    match sub_rx.recv_timeout(Duration::from_secs(15)) {
        Ok(Ok(())) => eprintln!("subscribed to tick_output"),
        Ok(Err(e)) => {
            eprintln!("SpacetimeDB subscription error: {e}");
            std::process::exit(1);
        }
        Err(_) => {
            eprintln!("timed out subscribing to tick_output");
            std::process::exit(1);
        }
    }

    // 3. Call init_world and wait for completion BEFORE binding UDP ports.
    let rng_salt = now_nanos();
    let (init_tx, init_rx) = mpsc::channel::<Result<(), String>>();
    conn.reducers
        .init_world_then(
            seed,
            rng_salt,
            map.cells,
            map.free,
            map.hot,
            dev_cheats,
            move |_ctx, res| {
                let r = match res {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(format!("init_world failed: {e}")),
                    Err(e) => Err(format!("init_world transport error: {e:?}")),
                };
                let _ = init_tx.send(r);
            },
        )
        .expect("failed to invoke init_world");

    match init_rx.recv_timeout(Duration::from_secs(15)) {
        Ok(Ok(())) => eprintln!("init_world completed (hotspot_seed={seed}, dev_cheats={dev_cheats})"),
        Ok(Err(e)) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
        Err(_) => {
            eprintln!("timed out waiting for init_world");
            std::process::exit(1);
        }
    }

    // 4. Bind UDP sockets (PORT..PORT+15) and start 16 mio IO threads.
    let stats = Arc::new(NetStats::default());
    let ios = udp::start(&bind, port..port + nports, senders, stats.clone())
        .expect("failed to bind UDP sockets");
    eprintln!(
        "tidepool udp-gateway on {bind}:{port}-{} | io threads {nports} | fan-out threads {workers} | hotspot seed {seed}",
        port + nports - 1,
    );

    // 5. Main 20 Hz tick loop.
    let mut world = GatewayWorld::new();
    let mut conn_peers: HashMap<u32, Arc<Session>> = HashMap::new();
    let mut scratch: Vec<NetEv> = Vec::with_capacity(4096);
    let mut inputs_cap: usize = 4096;
    let mut expected_tick: u32 = 0;

    let start = Instant::now();
    let mut next = start;
    let mut prof = Prof::default();
    let mut last_report = Instant::now();

    loop {
        let t0 = Instant::now();

        // Drain all 16 IO inboxes into a single binary `inputs` buffer.
        let mut inputs = Vec::with_capacity(inputs_cap);
        for io in &ios {
            let mut g = io.inbox.lock().unwrap();
            if !g.is_empty() {
                scratch.append(&mut g);
            }
        }
        for ev in scratch.drain(..) {
            match ev {
                NetEv::Open { conn, session } => {
                    conn_peers.insert(conn, session);
                    encode_open(&mut inputs, conn);
                }
                NetEv::Close { conn } => {
                    conn_peers.remove(&conn);
                    encode_close(&mut inputs, conn);
                }
                NetEv::Msg { conn, msg } => {
                    encode_msg(&mut inputs, conn, &msg);
                }
            }
        }
        inputs_cap = inputs_cap.max(inputs.len());

        // Invoke authoritative step_tick in SpacetimeDB and await TickOutput.
        if let Err(e) = conn.reducers.step_tick(inputs) {
            eprintln!("step_tick send failed: {e:?}");
            std::process::exit(1);
        }
        let out = loop {
            match tick_rx.recv_timeout(Duration::from_secs(10)) {
                Ok(row) => {
                    if row.tick == u32::MAX {
                        // Optional init_world sentinel, skip.
                        continue;
                    }
                    break row;
                }
                Err(e) => {
                    eprintln!("timed out waiting for tick_output (tick {expected_tick}): {e:?}");
                    std::process::exit(1);
                }
            }
        };
        let t1 = Instant::now();

        world.apply_tick_output(
            out.tick,
            out.online,
            &out.snapshot,
            &out.joins,
            &out.leaves,
            &out.unicast,
            &out.chats,
            &out.kills,
            &mut conn_peers,
        );
        world.encode_and_grid();
        let t2 = Instant::now();

        let bytes = world.fanout(&out.broadcast, &stats);
        for io in &ios {
            io.tick_flush();
        }
        world.end_tick();
        let t3 = Instant::now();

        expected_tick = out.tick.wrapping_add(1);

        let step_us = (t1 - t0).as_micros() as u64;
        let grid_us = (t2 - t1).as_micros() as u64;
        let fan_us = (t3 - t2).as_micros() as u64;
        let tot_us = (t3 - t0).as_micros() as u64;

        prof.ticks += 1;
        prof.step_tick_us += step_us;
        prof.grid_us += grid_us;
        prof.fanout_us += fan_us;
        prof.total_us += tot_us;
        prof.worst_us = prof.worst_us.max(tot_us);
        prof.bytes += bytes;

        if prof_every_tick {
            eprintln!(
                "tick={} players={} step_tick_us={} grid_us={} fanout_us={} total_tick_us={}",
                out.tick, out.online, step_us, grid_us, fan_us, tot_us
            );
        } else if last_report.elapsed() >= Duration::from_secs(5) {
            let n = prof.ticks.max(1);
            let secs = last_report.elapsed().as_secs_f64();
            eprintln!(
                "tick {} | players {} | avg step_tick_us {} grid_us {} fanout_us {} total_tick_us {} | worst_us {} | late {} | out {:.1} MB/s ({} B/player/s) | conns +{} -{} slow-kicks {} udp-tx-drops {}",
                out.tick,
                out.online,
                prof.step_tick_us / n,
                prof.grid_us / n,
                prof.fanout_us / n,
                prof.total_us / n,
                prof.worst_us,
                prof.late,
                prof.bytes as f64 / secs / 1e6,
                if out.online > 0 {
                    (prof.bytes as f64 / secs / out.online as f64) as u64
                } else {
                    0
                },
                stats.accepted.load(Ordering::Relaxed),
                stats.closed.load(Ordering::Relaxed),
                stats.slow_kicks.load(Ordering::Relaxed),
                stats.tx_drops.load(Ordering::Relaxed),
            );
            prof = Prof::default();
            last_report = Instant::now();
        }

        next += TICK;
        let now = Instant::now();
        if next > now {
            std::thread::sleep(next - now);
        } else {
            prof.late += 1;
            if now - next > Duration::from_secs(1) {
                next = now;
            }
        }
    }
}

/// Raise the soft fd limit to the hard limit.
fn raise_fd_limit() {
    #[cfg(unix)]
    unsafe {
        let mut r = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut r) == 0 {
            let want = if cfg!(target_os = "macos") {
                r.rlim_max.min(24576)
            } else {
                r.rlim_max
            };
            if r.rlim_cur < want {
                r.rlim_cur = want;
                libc::setrlimit(libc::RLIMIT_NOFILE, &r);
            }
            libc::getrlimit(libc::RLIMIT_NOFILE, &mut r);
            eprintln!("fd limit: {}", r.rlim_cur);
        }
    }
}
