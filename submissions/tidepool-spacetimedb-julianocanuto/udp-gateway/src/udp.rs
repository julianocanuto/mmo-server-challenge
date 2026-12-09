//! UDP transport (16 ports, 1 mio IO thread per port, UDP_SEGMENT GSO + sendmmsg).
//!
//! Ported faithfully from `crates/server/src/udp.rs` for 100% wire-protocol compatibility
//! with `tide-bot` and `crates/bridge`.

use crate::proto::{for_each_frame, parse_client, CMsg, S_BOBBERS, S_STATE, S_TICK_END, STATE_RECORD};
use crate::udp_wire::*;
use mio::net::UdpSocket as MioUdp;
use mio::{Events, Interest, Poll, Token, Waker};
use std::cell::RefCell;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{BuildHasher, Hash, Hasher};
use std::io::ErrorKind;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Drop a client whose unsent reliable backlog exceeds this.
pub const MAX_BACKLOG: usize = 512 << 10;
/// Drop a client that sends more than this many bytes between two ticks.
pub const MAX_BYTES_PER_TICK: usize = 256 << 10;
/// Drop a client that sends more than this many packets between two ticks.
pub const MAX_MSGS_PER_TICK: u32 = 256;
/// Resend an unacked reliable message after this many ticks.
pub const RESEND_TICKS: u32 = 5;
/// Drop a client we haven't heard from in this long.
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);
const NEVER: u32 = u32::MAX;
const SOCK_BUF: usize = 32 << 20;

static NEXT_CONN: AtomicU32 = AtomicU32::new(1);

pub fn next_conn_id() -> u32 {
    NEXT_CONN.fetch_add(1, Ordering::Relaxed)
}

#[derive(Default)]
pub struct NetStats {
    pub bytes_out: AtomicU64,
    pub bytes_in: AtomicU64,
    pub accepted: AtomicU64,
    pub closed: AtomicU64,
    pub slow_kicks: AtomicU64,
    pub tx_drops: AtomicU64,
}

pub enum NetEv {
    Open { conn: u32, session: Arc<Session> },
    Msg { conn: u32, msg: CMsg },
    Close { conn: u32 },
}

pub struct IoHandle {
    pub inbox: Mutex<Vec<NetEv>>,
    flush: AtomicBool,
    waker: Waker,
}

impl IoHandle {
    pub fn new(waker: Waker) -> Self {
        IoHandle {
            inbox: Mutex::new(Vec::new()),
            flush: AtomicBool::new(false),
            waker,
        }
    }

    pub fn take_flush(&self) -> bool {
        self.flush.swap(false, Ordering::AcqRel)
    }

    pub fn tick_flush(&self) {
        self.flush.store(true, Ordering::Release);
        let _ = self.waker.wake();
    }
}

enum Body {
    Own(Vec<u8>),
    Shared(Arc<Vec<u8>>),
}

impl Body {
    fn bytes(&self) -> &[u8] {
        match self {
            Body::Own(v) => v,
            Body::Shared(a) => a,
        }
    }
}

struct RelOut {
    seq: u32,
    body: Body,
    sent_tick: u32,
}

#[derive(Default)]
pub struct SessState {
    out: VecDeque<RelOut>,
    next_seq: u32,
    out_bytes: usize,
    recv_next: u32,
    ooo: BTreeMap<u32, Vec<u8>>,
}

pub struct Session {
    pub id: u32,
    pub addr: SocketAddr,
    pub sock: usize,
    pub kill: AtomicBool,
    st: Mutex<SessState>,
}

impl Session {
    #[cfg(test)]
    pub fn new_for_test(id: u32, addr: SocketAddr) -> Self {
        Session {
            id,
            addr,
            sock: 0,
            kill: AtomicBool::new(false),
            st: Mutex::new(SessState {
                next_seq: 1,
                recv_next: 1,
                ..Default::default()
            }),
        }
    }
}

/// The server's sockets, one per port. Fan-out workers send on them too.
static SOCKETS: OnceLock<Vec<UdpSocket>> = OnceLock::new();

fn sockets() -> &'static [UdpSocket] {
    SOCKETS.get().map(|v| v.as_slice()).unwrap_or(&[])
}

/// Optional dedicated sender threads (`--senders N`).
static SENDERS: OnceLock<Vec<std::sync::mpsc::Sender<Vec<Out>>>> = OnceLock::new();
static RETURNED: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

pub fn start(
    bind: &str,
    ports: std::ops::Range<u16>,
    senders: usize,
    stats: Arc<NetStats>,
) -> std::io::Result<Vec<Arc<IoHandle>>> {
    if senders > 0 {
        let mut txs = Vec::new();
        for i in 0..senders {
            let (tx, rx) = std::sync::mpsc::channel::<Vec<Out>>();
            txs.push(tx);
            let st = stats.clone();
            std::thread::Builder::new()
                .name(format!("udp-send-{i}"))
                .spawn(move || {
                    for mut q in rx {
                        let sock = q[0].sock;
                        let (dropped, bytes) = send_batch(&sockets()[sock], &q);
                        st.bytes_out.fetch_add(bytes as u64, Ordering::Relaxed);
                        if dropped > 0 {
                            st.tx_drops.fetch_add(dropped as u64, Ordering::Relaxed);
                        }
                        let mut r = RETURNED.lock().unwrap();
                        if r.len() < 1 << 16 {
                            r.extend(q.drain(..).map(|o| o.buf));
                        }
                    }
                })?;
        }
        let _ = SENDERS.set(txs);
    }
    let mut socks = Vec::new();
    for port in ports {
        let s = UdpSocket::bind(format!("{bind}:{port}"))?;
        s.set_nonblocking(true)?;
        set_buffers(&s);
        socks.push(s);
    }
    let clones: Vec<UdpSocket> = socks
        .iter()
        .map(|s| s.try_clone())
        .collect::<Result<_, _>>()?;
    SOCKETS
        .set(socks)
        .map_err(|_| std::io::Error::other("udp already started"))?;
    let secret = RandomState::new();
    let mut handles = Vec::new();
    for (i, s) in clones.into_iter().enumerate() {
        let poll = Poll::new()?;
        let waker = Waker::new(poll.registry(), Token(usize::MAX))?;
        let mut sock = MioUdp::from_std(s);
        poll.registry()
            .register(&mut sock, Token(0), Interest::READABLE)?;
        let h = Arc::new(IoHandle::new(waker));
        handles.push(h.clone());
        let (st, secret) = (stats.clone(), secret.clone());
        std::thread::Builder::new()
            .name(format!("udp-{i}"))
            .spawn(move || IoThread::new(i, sock, h, st, secret).run(poll))?;
    }
    Ok(handles)
}

fn set_buffers(s: &UdpSocket) {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        let v = SOCK_BUF as libc::c_int;
        let sz = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        unsafe {
            libc::setsockopt(
                s.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &v as *const _ as *const _,
                sz,
            );
            libc::setsockopt(
                s.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                &v as *const _ as *const _,
                sz,
            );
            #[cfg(target_os = "linux")]
            {
                let df: libc::c_int = libc::IP_PMTUDISC_DO;
                libc::setsockopt(
                    s.as_raw_fd(),
                    libc::IPPROTO_IP,
                    libc::IP_MTU_DISCOVER,
                    &df as *const _ as *const _,
                    sz,
                );
            }
        }
    }
}

// ------------------------------------------------------------ receive side

struct Local {
    s: Arc<Session>,
    conn: u32,
    nonce: u64,
    last_rx: Instant,
    msgs: u32,
    bytes: usize,
}

struct IoCore {
    idx: usize,
    stats: Arc<NetStats>,
    secret: RandomState,
    sessions: HashMap<SocketAddr, Local>,
    inbox: Vec<NetEv>,
    t0: Instant,
}

impl IoCore {
    fn new(idx: usize, stats: Arc<NetStats>, secret: RandomState) -> Self {
        IoCore {
            idx,
            stats,
            secret,
            sessions: HashMap::new(),
            inbox: Vec::new(),
            t0: Instant::now(),
        }
    }

    fn cookie(&self, addr: SocketAddr, nonce: u64, epoch: u64) -> u64 {
        let mut h = self.secret.build_hasher();
        (addr, nonce, epoch).hash(&mut h);
        h.finish()
    }

    fn epoch(&self) -> u64 {
        self.t0.elapsed().as_secs() / 10
    }

    fn close(&mut self, addr: SocketAddr, say_bye: bool, reply: &mut impl FnMut(SocketAddr, &[u8])) {
        if let Some(l) = self.sessions.remove(&addr) {
            if say_bye {
                let mut d = [0u8; 5];
                d[0] = K_BYE;
                d[1..5].copy_from_slice(&l.s.id.to_le_bytes());
                reply(addr, &d);
            }
            l.s.kill.store(true, Ordering::Relaxed);
            self.inbox.push(NetEv::Close { conn: l.conn });
            self.stats.closed.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_datagram(
        &mut self,
        d: &[u8],
        addr: SocketAddr,
        reply: &mut impl FnMut(SocketAddr, &[u8]),
    ) {
        if d.is_empty() {
            return;
        }
        let u64at = |i: usize| u64::from_le_bytes(d[i..i + 8].try_into().unwrap());
        match d[0] {
            K_HELLO if d.len() >= HELLO_MIN => {
                let nonce = u64at(1);
                let mut r = [0u8; 17];
                r[0] = K_CHALLENGE;
                r[1..9].copy_from_slice(&nonce.to_le_bytes());
                r[9..17].copy_from_slice(&self.cookie(addr, nonce, self.epoch()).to_le_bytes());
                reply(addr, &r);
            }
            K_CONNECT if d.len() >= 17 => {
                let (nonce, cookie) = (u64at(1), u64at(9));
                let e = self.epoch();
                if cookie != self.cookie(addr, nonce, e)
                    && cookie != self.cookie(addr, nonce, e.wrapping_sub(1))
                {
                    return;
                }
                if let Some(l) = self.sessions.get(&addr) {
                    if l.nonce == nonce {
                        let mut r = [0u8; 13];
                        r[0] = K_ACCEPT;
                        r[1..9].copy_from_slice(&nonce.to_le_bytes());
                        r[9..13].copy_from_slice(&l.s.id.to_le_bytes());
                        reply(addr, &r);
                        return;
                    }
                    self.close(addr, false, reply);
                }
                let conn = next_conn_id();
                let id = (self.cookie(addr, nonce, u64::MAX) as u32) | 1;
                let s = Arc::new(Session {
                    id,
                    addr,
                    sock: self.idx,
                    kill: AtomicBool::new(false),
                    st: Mutex::new(SessState {
                        next_seq: 1,
                        recv_next: 1,
                        ..Default::default()
                    }),
                });
                self.sessions.insert(
                    addr,
                    Local {
                        s: s.clone(),
                        conn,
                        nonce,
                        last_rx: Instant::now(),
                        msgs: 0,
                        bytes: 0,
                    },
                );
                self.stats.accepted.fetch_add(1, Ordering::Relaxed);
                self.inbox.push(NetEv::Open { conn, session: s });
                let mut r = [0u8; 13];
                r[0] = K_ACCEPT;
                r[1..9].copy_from_slice(&nonce.to_le_bytes());
                r[9..13].copy_from_slice(&id.to_le_bytes());
                reply(addr, &r);
            }
            K_DATA => {
                let mut rel = Vec::new();
                let Some((hdr, _)) = parse_data_into(d, &mut rel) else {
                    return;
                };
                let Some(l) = self.sessions.get_mut(&addr) else {
                    return;
                };
                if hdr.session != l.s.id {
                    return;
                }
                l.last_rx = Instant::now();
                l.bytes += d.len();
                let conn = l.conn;
                let mut ok = l.bytes <= MAX_BYTES_PER_TICK;
                let mut count = 0u32;
                {
                    let mut st = l.s.st.lock().unwrap();
                    while st.out.front().is_some_and(|m| m.seq < hdr.ack) {
                        let m = st.out.pop_front().unwrap();
                        st.out_bytes -= m.body.bytes().len();
                    }
                    for (seq, body) in rel {
                        if seq < st.recv_next {
                            continue;
                        }
                        if seq > st.recv_next {
                            if st.ooo.len() < 64 {
                                st.ooo.entry(seq).or_insert_with(|| body.to_vec());
                            }
                            continue;
                        }
                        ok &= deliver(body, conn, &mut self.inbox, &mut count);
                        st.recv_next += 1;
                        loop {
                            let next = st.recv_next;
                            let Some(b) = st.ooo.remove(&next) else {
                                break;
                            };
                            ok &= deliver(&b, conn, &mut self.inbox, &mut count);
                            st.recv_next += 1;
                        }
                    }
                }
                l.msgs += count;
                if !ok || l.msgs > MAX_MSGS_PER_TICK {
                    self.close(addr, true, reply);
                }
            }
            K_BYE => {
                if self.sessions.get(&addr).is_some_and(|l| {
                    d.len() >= 5 && u32::from_le_bytes(d[1..5].try_into().unwrap()) == l.s.id
                }) {
                    self.close(addr, false, reply);
                }
            }
            _ => {}
        }
    }
}

struct IoThread {
    sock: MioUdp,
    h: Arc<IoHandle>,
    core: IoCore,
}

impl IoThread {
    fn new(
        idx: usize,
        sock: MioUdp,
        h: Arc<IoHandle>,
        stats: Arc<NetStats>,
        secret: RandomState,
    ) -> Self {
        IoThread {
            sock,
            h,
            core: IoCore::new(idx, stats, secret),
        }
    }

    fn run(mut self, mut poll: Poll) {
        let mut events = Events::with_capacity(64);
        let mut dead: Vec<SocketAddr> = Vec::with_capacity(64);
        let mut last_sweep = Instant::now();
        #[cfg(target_os = "linux")]
        let mut rx_bufs = vec![[0u8; 2048]; 64];
        #[cfg(target_os = "linux")]
        let mut rx_addrs: [libc::sockaddr_storage; 64] = unsafe { std::mem::zeroed() };
        #[cfg(target_os = "linux")]
        let mut rx_iovs: [libc::iovec; 64] = unsafe { std::mem::zeroed() };
        #[cfg(target_os = "linux")]
        let mut rx_msgs: [libc::mmsghdr; 64] = unsafe { std::mem::zeroed() };
        #[cfg(not(target_os = "linux"))]
        let mut buf = vec![0u8; 65536];

        let sock = &self.sock;
        loop {
            let _ = poll.poll(&mut events, Some(Duration::from_millis(20)));
            if self.h.take_flush() {
                for l in self.core.sessions.values_mut() {
                    l.msgs = 0;
                    l.bytes = 0;
                }
            }
            let mut reply = |addr: SocketAddr, d: &[u8]| {
                let _ = sock.send_to(d, addr);
            };
            #[cfg(target_os = "linux")]
            {
                use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
                use std::os::fd::AsRawFd;
                let fd = sock.as_raw_fd();
                loop {
                    for i in 0..64 {
                        rx_iovs[i].iov_base = rx_bufs[i].as_mut_ptr() as *mut _;
                        rx_iovs[i].iov_len = rx_bufs[i].len();
                        rx_msgs[i].msg_hdr.msg_name = &mut rx_addrs[i] as *mut _ as *mut _;
                        rx_msgs[i].msg_hdr.msg_namelen =
                            std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
                        rx_msgs[i].msg_hdr.msg_iov = &mut rx_iovs[i];
                        rx_msgs[i].msg_hdr.msg_iovlen = 1;
                        rx_msgs[i].msg_hdr.msg_control = std::ptr::null_mut();
                        rx_msgs[i].msg_hdr.msg_controllen = 0;
                        rx_msgs[i].msg_hdr.msg_flags = 0;
                        rx_msgs[i].msg_len = 0;
                    }
                    let n = unsafe {
                        libc::recvmmsg(
                            fd,
                            rx_msgs.as_mut_ptr(),
                            64,
                            libc::MSG_DONTWAIT,
                            std::ptr::null_mut(),
                        )
                    };
                    if n <= 0 {
                        let err = std::io::Error::last_os_error().kind();
                        if err == ErrorKind::Interrupted {
                            continue;
                        }
                        break;
                    }
                    let mut total_in = 0u64;
                    for i in 0..n as usize {
                        let len = rx_msgs[i].msg_len as usize;
                        total_in += len as u64;
                        let addr = unsafe {
                            match rx_addrs[i].ss_family as libc::c_int {
                                libc::AF_INET => {
                                    let a = &*(&rx_addrs[i] as *const _ as *const libc::sockaddr_in);
                                    SocketAddr::new(
                                        IpAddr::V4(Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr))),
                                        u16::from_be(a.sin_port),
                                    )
                                }
                                libc::AF_INET6 => {
                                    let a =
                                        &*(&rx_addrs[i] as *const _ as *const libc::sockaddr_in6);
                                    SocketAddr::new(
                                        IpAddr::V6(Ipv6Addr::from(a.sin6_addr.s6_addr)),
                                        u16::from_be(a.sin6_port),
                                    )
                                }
                                _ => continue,
                            }
                        };
                        self.core.on_datagram(&rx_bufs[i][..len], addr, &mut reply);
                    }
                    self.core
                        .stats
                        .bytes_in
                        .fetch_add(total_in, Ordering::Relaxed);
                    if (n as usize) < 64 {
                        break;
                    }
                }
            }
            #[cfg(not(target_os = "linux"))]
            loop {
                match sock.recv_from(&mut buf) {
                    Ok((n, addr)) => {
                        self.core
                            .stats
                            .bytes_in
                            .fetch_add(n as u64, Ordering::Relaxed);
                        self.core.on_datagram(&buf[..n], addr, &mut reply);
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            let now = Instant::now();
            if now - last_sweep >= Duration::from_millis(50) {
                last_sweep = now;
                dead.clear();
                for (&a, l) in &self.core.sessions {
                    if l.s.kill.load(Ordering::Relaxed) || now - l.last_rx > IDLE_TIMEOUT {
                        dead.push(a);
                    }
                }
                for &a in &dead {
                    self.core.close(a, true, &mut reply);
                }
            }
            if !self.core.inbox.is_empty() {
                self.h.inbox.lock().unwrap().append(&mut self.core.inbox);
            }
        }
    }
}

/// Parse a reliable message's frames into game messages. False on garbage.
fn deliver(body: &[u8], conn: u32, inbox: &mut Vec<NetEv>, count: &mut u32) -> bool {
    match for_each_frame(body, |op, payload| match parse_client(op, payload) {
        Some(CMsg::Ext) => {
            *count += 1;
            true
        }
        Some(msg) => {
            *count += 1;
            inbox.push(NetEv::Msg { conn, msg });
            true
        }
        None => false,
    }) {
        Ok(used) => used == body.len(),
        Err(()) => false,
    }
}

// ------------------------------------------------------------ send side

thread_local! {
    static TX: RefCell<Tx> = RefCell::new(Tx::default());
}

struct Out {
    sock: usize,
    addr: SocketAddr,
    buf: Vec<u8>,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    segs: usize,
}

#[derive(Default)]
struct Tx {
    queues: Vec<Vec<Out>>,
    pool: Vec<Vec<u8>>,
}

const BATCH: usize = 64;
const MAX_SEGS: usize = 40;

impl Tx {
    fn buf(&mut self) -> Vec<u8> {
        if self.pool.is_empty() && SENDERS.get().is_some() {
            let mut r = RETURNED.lock().unwrap();
            let n = r.len().min(BATCH);
            let at = r.len() - n;
            self.pool.extend(r.drain(at..));
        }
        let mut b = self
            .pool
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(4 * DGRAM_MAX));
        b.clear();
        b
    }

    fn push(&mut self, sock: usize, out: Out, stats: &NetStats) {
        if self.queues.len() <= sock {
            self.queues.resize_with(sock + 1, || Vec::with_capacity(BATCH));
        }
        self.queues[sock].push(out);
        if self.queues[sock].len() >= BATCH {
            self.flush_one(sock, stats);
        }
    }

    fn flush_one(&mut self, sock: usize, stats: &NetStats) {
        if self.queues[sock].is_empty() {
            return;
        }
        if let Some(senders) = SENDERS.get() {
            let q = std::mem::replace(&mut self.queues[sock], Vec::with_capacity(BATCH));
            let _ = senders[sock % senders.len()].send(q);
            return;
        }
        let mut q = std::mem::take(&mut self.queues[sock]);
        let (dropped, bytes) = send_batch(&sockets()[sock], &q);
        stats.bytes_out.fetch_add(bytes as u64, Ordering::Relaxed);
        if dropped > 0 {
            stats.tx_drops.fetch_add(dropped as u64, Ordering::Relaxed);
        }
        for o in q.drain(..) {
            if self.pool.len() < 256 {
                self.pool.push(o.buf);
            }
        }
        self.queues[sock] = q;
    }

    fn flush_all(&mut self, stats: &NetStats) {
        for s in 0..self.queues.len() {
            self.flush_one(s, stats);
        }
    }
}

pub fn flush_workers(stats: &NetStats) {
    TX.with(|tx| tx.borrow_mut().flush_all(stats));
    rayon::broadcast(|_| TX.with(|tx| tx.borrow_mut().flush_all(stats)));
}

#[cfg(target_os = "linux")]
fn send_batch(sock: &UdpSocket, q: &[Out]) -> (usize, usize) {
    use std::os::fd::AsRawFd;
    const SOL_UDP: libc::c_int = 17;
    const UDP_SEGMENT: libc::c_int = 103;
    let fd = sock.as_raw_fd();
    let (mut total_dropped, mut total_bytes) = (0usize, 0usize);

    let mut addrs: [libc::sockaddr_in; BATCH] = unsafe { std::mem::zeroed() };
    let mut iovs: [libc::iovec; BATCH] = unsafe { std::mem::zeroed() };
    let mut cmsgs: [[u64; 4]; BATCH] = [[0u64; 4]; BATCH];
    let mut msgs: [libc::mmsghdr; BATCH] = unsafe { std::mem::zeroed() };
    let mut segs: [usize; BATCH] = [0; BATCH];

    for chunk in q.chunks(BATCH) {
        let mut count = 0usize;
        for o in chunk {
            let SocketAddr::V4(v4) = o.addr else { continue };
            addrs[count] = libc::sockaddr_in {
                sin_family: libc::AF_INET as libc::sa_family_t,
                sin_port: v4.port().to_be(),
                sin_addr: libc::in_addr {
                    s_addr: u32::from_ne_bytes(v4.ip().octets()),
                },
                sin_zero: [0; 8],
            };
            iovs[count] = libc::iovec {
                iov_base: o.buf.as_ptr() as *mut _,
                iov_len: o.buf.len(),
            };
            segs[count] = o.segs;
            count += 1;
        }
        for i in 0..count {
            let mut h: libc::msghdr = unsafe { std::mem::zeroed() };
            h.msg_name = &mut addrs[i] as *mut _ as *mut _;
            h.msg_namelen = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
            h.msg_iov = &mut iovs[i];
            h.msg_iovlen = 1;
            if segs[i] > 1 {
                cmsgs[i] = [0u64; 4];
                unsafe {
                    h.msg_control = cmsgs[i].as_mut_ptr() as *mut _;
                    h.msg_controllen = libc::CMSG_SPACE(2) as _;
                    let c = libc::CMSG_FIRSTHDR(&h);
                    (*c).cmsg_level = SOL_UDP;
                    (*c).cmsg_type = UDP_SEGMENT;
                    (*c).cmsg_len = libc::CMSG_LEN(2) as _;
                    std::ptr::write_unaligned(libc::CMSG_DATA(c) as *mut u16, DGRAM_MAX as u16);
                }
            }
            msgs[i] = libc::mmsghdr {
                msg_hdr: h,
                msg_len: 0,
            };
        }
        let mut done = 0usize;
        while done < count {
            let r = unsafe {
                libc::sendmmsg(
                    fd,
                    msgs[done..].as_mut_ptr(),
                    (count - done) as u32,
                    0,
                )
            };
            if r <= 0 {
                if std::io::Error::last_os_error().kind() == ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            for m in &msgs[done..done + r as usize] {
                total_bytes += m.msg_len as usize;
            }
            done += r as usize;
        }
        total_dropped += segs[done..count].iter().sum::<usize>();
    }
    (total_dropped, total_bytes)
}

#[cfg(not(target_os = "linux"))]
fn send_batch(sock: &UdpSocket, q: &[Out]) -> (usize, usize) {
    let (mut dropped, mut bytes) = (0, 0);
    for o in q {
        for d in o.buf.chunks(DGRAM_MAX) {
            match sock.send_to(d, o.addr) {
                Ok(n) => bytes += n,
                Err(_) => dropped += 1,
            }
        }
    }
    (dropped, bytes)
}

/// Packs one client's tick into DGRAM_MAX-byte segments of one buffer.
pub(crate) struct Packer {
    buf: Vec<u8>,
    start: usize,
    nrel_at: usize,
    n: u16,
    segs: usize,
    hdr: (u32, u32, u32, u32),
}

impl Packer {
    pub(crate) fn new(buf: Vec<u8>, hdr: (u32, u32, u32, u32)) -> Self {
        let mut p = Packer {
            buf,
            start: 0,
            nrel_at: 0,
            n: 0,
            segs: 0,
            hdr,
        };
        p.open();
        p
    }

    fn open(&mut self) {
        self.start = self.buf.len();
        let (s, a, t, r) = self.hdr;
        self.nrel_at = put_data_header(&mut self.buf, s, a, t, r, self.segs as u8, 0);
        self.n = 0;
        self.segs += 1;
    }

    #[inline]
    fn room(&self) -> usize {
        DGRAM_MAX - (self.buf.len() - self.start)
    }

    #[inline]
    fn has_content(&self) -> bool {
        self.buf.len() - self.start > DATA_HDR
    }

    fn next(&mut self) {
        set_nrel(&mut self.buf, self.nrel_at, self.n);
        self.buf.resize(self.start + DGRAM_MAX, 0);
        self.open();
    }

    pub(crate) fn rel(&mut self, seq: u32, body: &[u8]) {
        if REL_HDR + body.len() > self.room() && self.has_content() {
            self.next();
        }
        put_rel(&mut self.buf, seq, body);
        self.n += 1;
    }

    /// Write `S_STATE` frames directly from `sends` + `recs` without intermediate buffering.
    pub(crate) fn write_state_direct(
        &mut self,
        tick: u32,
        sends: &[u32],
        recs: &[[u8; STATE_RECORD]],
    ) {
        const STATE_HDR: usize = 3 + 4 + 2;
        if sends.is_empty() {
            return;
        }
        let tick_b = tick.to_le_bytes();
        let mut pos = 0usize;
        while pos < sends.len() {
            let fit = self.room().saturating_sub(STATE_HDR) / STATE_RECORD;
            if fit == 0 {
                self.next();
                continue;
            }
            let k = fit.min(sends.len() - pos);
            let body = 1 + 4 + 2 + k * STATE_RECORD;
            self.buf.extend_from_slice(&(body as u16).to_le_bytes());
            self.buf.push(S_STATE);
            self.buf.extend_from_slice(&tick_b);
            self.buf.extend_from_slice(&(k as u16).to_le_bytes());
            for &q in &sends[pos..pos + k] {
                self.buf.extend_from_slice(&recs[q as usize]);
            }
            pos += k;
        }
    }

    /// Write `S_BOBBERS` frames directly without intermediate buffering.
    pub(crate) fn write_bobbers_direct(&mut self, tick: u32, bobs: &[(u32, (i8, i8))]) {
        const BOB_HDR: usize = 3 + 4 + 2;
        const BOB_REC: usize = 6;
        if bobs.is_empty() {
            return;
        }
        let tick_b = tick.to_le_bytes();
        let mut pos = 0usize;
        while pos < bobs.len() {
            let fit = (self.room().saturating_sub(BOB_HDR) / BOB_REC).min(200);
            if fit == 0 {
                self.next();
                continue;
            }
            let k = fit.min(bobs.len() - pos);
            let body = 1 + 4 + 2 + k * BOB_REC;
            self.buf.extend_from_slice(&(body as u16).to_le_bytes());
            self.buf.push(S_BOBBERS);
            self.buf.extend_from_slice(&tick_b);
            self.buf.extend_from_slice(&(k as u16).to_le_bytes());
            for &(id, (bx, by)) in &bobs[pos..pos + k] {
                self.buf.extend_from_slice(&id.to_le_bytes());
                self.buf.push(bx as u8);
                self.buf.push(by as u8);
            }
            pos += k;
        }
    }

    /// Write `S_TICK_END` directly (always the last frame of the tick).
    #[inline]
    pub(crate) fn write_tick_end_direct(
        &mut self,
        tick: u32,
        move_seq: u32,
        vx: f32,
        vy: f32,
        state: u8,
        layer: u8,
    ) {
        const TICK_END_LEN: usize = 2 + 1 + 4 + 4 + 4 + 4 + 1 + 1; // 21 bytes
        if TICK_END_LEN > self.room() && self.has_content() {
            self.next();
        }
        let mut f = [0u8; TICK_END_LEN];
        f[0..2].copy_from_slice(&((TICK_END_LEN - 2) as u16).to_le_bytes());
        f[2] = S_TICK_END;
        f[3..7].copy_from_slice(&tick.to_le_bytes());
        f[7..11].copy_from_slice(&move_seq.to_le_bytes());
        f[11..15].copy_from_slice(&vx.to_le_bytes());
        f[15..19].copy_from_slice(&vy.to_le_bytes());
        f[19] = state;
        f[20] = layer;
        self.buf.extend_from_slice(&f);
    }

    /// Unreliable frames; STATE frames are split by record to fill each datagram.
    #[cfg(test)]
    pub(crate) fn unrel(&mut self, frames: &[u8]) {
        const STATE_HDR: usize = 3 + 4 + 2;
        let mut p = 0;
        while p + 2 <= frames.len() {
            let len = 2 + u16::from_le_bytes([frames[p], frames[p + 1]]) as usize;
            let f = &frames[p..p + len];
            p += len;
            if len <= self.room() {
                self.buf.extend_from_slice(f);
                continue;
            }
            if f[2] == S_STATE {
                let tick = &f[3..7];
                let mut recs = &f[STATE_HDR..];
                while !recs.is_empty() {
                    let fit = self.room().saturating_sub(STATE_HDR) / STATE_RECORD;
                    if fit == 0 {
                        self.next();
                        continue;
                    }
                    let k = fit.min(recs.len() / STATE_RECORD);
                    let body = 1 + 4 + 2 + k * STATE_RECORD;
                    self.buf.extend_from_slice(&(body as u16).to_le_bytes());
                    self.buf.push(S_STATE);
                    self.buf.extend_from_slice(tick);
                    self.buf.extend_from_slice(&(k as u16).to_le_bytes());
                    self.buf.extend_from_slice(&recs[..k * STATE_RECORD]);
                    recs = &recs[k * STATE_RECORD..];
                }
            } else {
                if self.has_content() {
                    self.next();
                }
                self.buf.extend_from_slice(f);
            }
        }
    }

    pub(crate) fn finish(mut self) -> (Vec<u8>, usize) {
        set_nrel(&mut self.buf, self.nrel_at, self.n);
        for k in 0..self.segs {
            self.buf[k * DGRAM_MAX + NSEG_AT] = self.segs as u8;
        }
        (self.buf, self.segs)
    }
}

/// Pack a tick's reliable + unreliable output for `s`, returning `(buf, segs)` or `None` if killed.
#[cfg(test)]
pub(crate) fn pack_tick_into(
    s: &Session,
    events: &[u8],
    bcast: &[Arc<Vec<u8>>],
    rel: &[u8],
    unrel: &[u8],
    tick: u32,
    buf: Vec<u8>,
    stats: &NetStats,
) -> Option<(Vec<u8>, usize)> {
    let mut st = s.st.lock().unwrap();
    let st = &mut *st;
    let add = |st: &mut SessState, body: Body| {
        st.out_bytes += body.bytes().len();
        let seq = st.next_seq;
        st.next_seq += 1;
        st.out.push_back(RelOut {
            seq,
            body,
            sent_tick: NEVER,
        });
    };
    split_frames(events, |c| add(st, Body::Own(c.to_vec())));
    for b in bcast {
        add(st, Body::Shared(b.clone()));
    }
    split_frames(rel, |c| add(st, Body::Own(c.to_vec())));
    if st.out_bytes > MAX_BACKLOG {
        stats.slow_kicks.fetch_add(1, Ordering::Relaxed);
        s.kill.store(true, Ordering::Relaxed);
        return None;
    }
    let hdr = (s.id, st.recv_next, tick, st.next_seq);
    let mut pk = Packer::new(buf, hdr);
    for m in st.out.iter_mut() {
        if m.sent_tick != NEVER && tick.wrapping_sub(m.sent_tick) < RESEND_TICKS {
            continue;
        }
        pk.rel(m.seq, m.body.bytes());
        m.sent_tick = tick;
    }
    pk.unrel(unrel);
    Some(pk.finish())
}

/// Queue one tick's output for a client directly from `sends`/`recs`/`bobs` (zero intermediate copy).
#[allow(clippy::too_many_arguments)]
pub fn send_tick_direct(
    s: &Session,
    events: &[u8],
    bcast: &[Arc<Vec<u8>>],
    rel: &[u8],
    sends: &[u32],
    recs: &[[u8; STATE_RECORD]],
    bobs: &[(u32, (i8, i8))],
    tick: u32,
    move_seq: u32,
    vx: f32,
    vy: f32,
    state: u8,
    layer: u8,
    stats: &NetStats,
) -> u64 {
    TX.with(|tx| {
        let tx = &mut *tx.borrow_mut();
        let buf = tx.buf();
        let (buf, segs) = {
            let mut st = s.st.lock().unwrap();
            let st = &mut *st;
            let add = |st: &mut SessState, body: Body| {
                st.out_bytes += body.bytes().len();
                let seq = st.next_seq;
                st.next_seq += 1;
                st.out.push_back(RelOut {
                    seq,
                    body,
                    sent_tick: NEVER,
                });
            };
            if !events.is_empty() {
                split_frames(events, |c| add(st, Body::Own(c.to_vec())));
            }
            for b in bcast {
                add(st, Body::Shared(b.clone()));
            }
            if !rel.is_empty() {
                split_frames(rel, |c| add(st, Body::Own(c.to_vec())));
            }
            if st.out_bytes > MAX_BACKLOG {
                stats.slow_kicks.fetch_add(1, Ordering::Relaxed);
                s.kill.store(true, Ordering::Relaxed);
                tx.pool.push(buf);
                return 0;
            }
            let hdr = (s.id, st.recv_next, tick, st.next_seq);
            let mut pk = Packer::new(buf, hdr);
            for m in st.out.iter_mut() {
                if m.sent_tick != NEVER && tick.wrapping_sub(m.sent_tick) < RESEND_TICKS {
                    continue;
                }
                pk.rel(m.seq, m.body.bytes());
                m.sent_tick = tick;
            }
            pk.write_state_direct(tick, sends, recs);
            pk.write_bobbers_direct(tick, bobs);
            pk.write_tick_end_direct(tick, move_seq, vx, vy, state, layer);
            pk.finish()
        };
        let total = buf.len() as u64;
        if segs <= MAX_SEGS {
            tx.push(
                s.sock,
                Out {
                    sock: s.sock,
                    addr: s.addr,
                    buf,
                    segs,
                },
                stats,
            );
        } else {
            for chunk in buf.chunks(MAX_SEGS * DGRAM_MAX) {
                let segs = chunk.len().div_ceil(DGRAM_MAX);
                let mut b = tx.buf();
                b.extend_from_slice(chunk);
                tx.push(
                    s.sock,
                    Out {
                        sock: s.sock,
                        addr: s.addr,
                        buf: b,
                        segs,
                    },
                    stats,
                );
            }
            tx.pool.push(buf);
        }
        total
    })
}

/// Split this tick's broadcast bytes into shared reliable chunks (once per tick).
pub fn chunk_broadcast(bcast: &[u8]) -> Vec<Arc<Vec<u8>>> {
    let mut v = Vec::new();
    split_frames(bcast, |c| v.push(Arc::new(c.to_vec())));
    v
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{begin, end, put_client, Put, S_INFO, S_TICK_END};
    use std::net::{IpAddr, Ipv4Addr};

    fn test_addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    #[test]
    fn handshake_cookie_and_duplicate_connect() {
        let stats = Arc::new(NetStats::default());
        let mut core = IoCore::new(0, stats.clone(), RandomState::new());
        let addr = test_addr(40001);
        let nonce = 0x1122_3344_5566_7788u64;

        // Short HELLO (< HELLO_MIN) ignored
        let mut replies: Vec<Vec<u8>> = Vec::new();
        core.on_datagram(&[K_HELLO, 1, 2, 3], addr, &mut |_, d| replies.push(d.to_vec()));
        assert!(replies.is_empty());

        // Valid HELLO -> CHALLENGE (17 bytes < 32 bytes)
        let mut hello = vec![0u8; HELLO_MIN];
        hello[0] = K_HELLO;
        hello[1..9].copy_from_slice(&nonce.to_le_bytes());
        core.on_datagram(&hello, addr, &mut |_, d| replies.push(d.to_vec()));
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].len(), 17);
        assert_eq!(replies[0][0], K_CHALLENGE);
        assert_eq!(u64::from_le_bytes(replies[0][1..9].try_into().unwrap()), nonce);
        let cookie = u64::from_le_bytes(replies[0][9..17].try_into().unwrap());

        // Bad cookie CONNECT ignored
        replies.clear();
        let mut bad_conn = vec![K_CONNECT];
        bad_conn.extend_from_slice(&nonce.to_le_bytes());
        bad_conn.extend_from_slice(&(cookie ^ 1).to_le_bytes());
        core.on_datagram(&bad_conn, addr, &mut |_, d| replies.push(d.to_vec()));
        assert!(replies.is_empty());
        assert!(core.inbox.is_empty());

        // Valid CONNECT -> ACCEPT + NetEv::Open
        let mut conn = vec![K_CONNECT];
        conn.extend_from_slice(&nonce.to_le_bytes());
        conn.extend_from_slice(&cookie.to_le_bytes());
        core.on_datagram(&conn, addr, &mut |_, d| replies.push(d.to_vec()));
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].len(), 13);
        assert_eq!(replies[0][0], K_ACCEPT);
        let sess_id = u32::from_le_bytes(replies[0][9..13].try_into().unwrap());
        assert_ne!(sess_id, 0);
        assert_eq!(core.inbox.len(), 1);
        assert!(matches!(core.inbox[0], NetEv::Open { .. }));

        // Duplicate CONNECT with same nonce re-sends ACCEPT without creating a new session
        replies.clear();
        core.inbox.clear();
        core.on_datagram(&conn, addr, &mut |_, d| replies.push(d.to_vec()));
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0][0], K_ACCEPT);
        assert_eq!(u32::from_le_bytes(replies[0][9..13].try_into().unwrap()), sess_id);
        assert!(core.inbox.is_empty());
    }

    #[test]
    fn reliable_lane_reorder_ack_retransmit_and_malformed_drop() {
        let stats = Arc::new(NetStats::default());
        let mut core = IoCore::new(0, stats.clone(), RandomState::new());
        let addr = test_addr(40002);
        let nonce = 77u64;

        let mut replies: Vec<Vec<u8>> = Vec::new();
        let mut hello = vec![0u8; HELLO_MIN];
        hello[0] = K_HELLO;
        hello[1..9].copy_from_slice(&nonce.to_le_bytes());
        core.on_datagram(&hello, addr, &mut |_, d| replies.push(d.to_vec()));
        let cookie = u64::from_le_bytes(replies[0][9..17].try_into().unwrap());
        replies.clear();
        let mut conn = vec![K_CONNECT];
        conn.extend_from_slice(&nonce.to_le_bytes());
        conn.extend_from_slice(&cookie.to_le_bytes());
        core.on_datagram(&conn, addr, &mut |_, d| replies.push(d.to_vec()));
        let sess_id = u32::from_le_bytes(replies[0][9..13].try_into().unwrap());
        let session = match core.inbox.pop().unwrap() {
            NetEv::Open { session, .. } => session,
            _ => panic!("expected Open"),
        };

        // Server queues a reliable INFO frame at tick 10
        let mut rel = Vec::new();
        let a = begin(&mut rel, S_INFO);
        rel.u32(1).str("bob");
        end(&mut rel, a);

        let (buf1, segs1) = pack_tick_into(&session, &[], &[], &rel, &[], 10, Vec::new(), &stats).unwrap();
        assert_eq!(segs1, 1);
        let d1 = parse_data(&buf1).unwrap();
        assert_eq!(d1.rel.len(), 1);
        assert_eq!(d1.rel[0].0, 1);

        // Tick 12 (< RESEND_TICKS=5): should NOT resend yet
        let (buf2, _) = pack_tick_into(&session, &[], &[], &[], &[], 12, Vec::new(), &stats).unwrap();
        assert_eq!(parse_data(&buf2).unwrap().rel.len(), 0);

        // Tick 15 (>= RESEND_TICKS=5): MUST resend seq 1
        let (buf3, _) = pack_tick_into(&session, &[], &[], &[], &[], 15, Vec::new(), &stats).unwrap();
        let d3 = parse_data(&buf3).unwrap();
        assert_eq!(d3.rel.len(), 1);
        assert_eq!(d3.rel[0].0, 1);

        // Client sends seq 2 out-of-order first, acking server seq 1 (ack=2)
        let mut f2 = Vec::new();
        put_client(&mut f2, &CMsg::Use { seq: 1 });
        let mut dg2 = Vec::new();
        let at = put_data_header(&mut dg2, sess_id, 2, 0, 3, 0, 1);
        put_rel(&mut dg2, 2, &f2);
        set_nrel(&mut dg2, at, 1);
        core.on_datagram(&dg2, addr, &mut |_, d| replies.push(d.to_vec()));
        assert!(core.inbox.is_empty()); // buffered waiting for seq 1

        // Server should no longer resend seq 1 (it was acked!)
        let (buf4, _) = pack_tick_into(&session, &[], &[], &[], &[], 25, Vec::new(), &stats).unwrap();
        assert_eq!(parse_data(&buf4).unwrap().rel.len(), 0);

        // Client sends seq 1 (HELLO) -> releases seq 1 then seq 2 in order!
        let mut f1 = Vec::new();
        put_client(&mut f1, &CMsg::Hello { name: "bob".into() });
        let mut dg1 = Vec::new();
        let at = put_data_header(&mut dg1, sess_id, 2, 0, 3, 0, 1);
        put_rel(&mut dg1, 1, &f1);
        set_nrel(&mut dg1, at, 1);
        core.on_datagram(&dg1, addr, &mut |_, d| replies.push(d.to_vec()));
        assert_eq!(core.inbox.len(), 2);
        assert!(matches!(core.inbox[0], NetEv::Msg { msg: CMsg::Hello { .. }, .. }));
        assert!(matches!(core.inbox[1], NetEv::Msg { msg: CMsg::Use { seq: 1 }, .. }));

        // Malformed core frame (unknown opcode 0x09) -> disconnects client with BYE + Close
        replies.clear();
        core.inbox.clear();
        let bad_frame = vec![1, 0, 0x09];
        let mut dg3 = Vec::new();
        let at = put_data_header(&mut dg3, sess_id, 2, 0, 4, 0, 1);
        put_rel(&mut dg3, 3, &bad_frame);
        set_nrel(&mut dg3, at, 1);
        core.on_datagram(&dg3, addr, &mut |_, d| replies.push(d.to_vec()));
        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0][0], K_BYE);
        assert!(matches!(core.inbox.last(), Some(NetEv::Close { .. })));
    }

    #[test]
    fn packer_splits_large_state_within_mtu() {
        let mut unrel = Vec::new();
        let a = begin(&mut unrel, S_STATE);
        unrel.u32(42).u16(250);
        for i in 0..250u32 {
            unrel.u32(i + 1).f32(10.0).f32(20.0).u8(0);
        }
        end(&mut unrel, a);
        let a = begin(&mut unrel, S_TICK_END);
        unrel.u32(42).u32(1).f32(10.0).f32(20.0).u8(0).u8(0);
        end(&mut unrel, a);

        let mut pk = Packer::new(Vec::new(), (99, 1, 42, 1));
        pk.unrel(&unrel);
        let (buf, segs) = pk.finish();
        assert!(segs >= 3);
        let mut total_recs = 0usize;
        let mut saw_tick_end = false;
        for (i, chunk) in buf.chunks(DGRAM_MAX).enumerate() {
            assert!(chunk.len() <= DGRAM_MAX);
            let d = parse_data(chunk).unwrap();
            assert_eq!(d.seg as usize, i);
            assert_eq!(d.nseg as usize, segs);
            assert_eq!(d.tick, 42);
            for_each_frame(d.unrel, |op, p| {
                if op == S_STATE {
                    let n = u16::from_le_bytes([p[4], p[5]]) as usize;
                    total_recs += n;
                } else if op == S_TICK_END {
                    saw_tick_end = true;
                }
                true
            })
            .unwrap();
        }
        assert_eq!(total_recs, 250);
        assert!(saw_tick_end);
    }

    #[test]
    fn slow_kick_on_max_backlog_exceeded() {
        let stats = Arc::new(NetStats::default());
        let session = Session::new_for_test(42, test_addr(40003));
        // Build a 1000-byte valid frame
        let mut frame = Vec::new();
        let a = begin(&mut frame, S_INFO);
        frame.u32(1);
        frame.extend_from_slice(&[b'x'; 990]);
        end(&mut frame, a);
        // Repeat enough times to exceed MAX_BACKLOG (512 KB)
        let mut big = Vec::new();
        for _ in 0..550 {
            big.extend_from_slice(&frame);
        }
        let res = pack_tick_into(&session, &big, &[], &[], &[], 1, Vec::new(), &stats);
        assert!(res.is_none());
        assert!(session.kill.load(Ordering::Relaxed));
        assert_eq!(stats.slow_kicks.load(Ordering::Relaxed), 1);
    }
}
