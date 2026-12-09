// The fight minigame. MUST stay bit-for-bit identical to crates/common/src/sim.rs:
// the server replays your button toggles and only credits the catch if it
// lands there too. Only + - * / comparisons and Math.floor on doubles.

export const STYLES = ['steady', 'darter', 'bulldog', 'runner', 'jumper'];

export class FightSim {
  constructor(seed, p) {
    this.s = seed;
    this.h = p.h; this.fill = p.fill; this.drain = p.drain;
    this.sc = p.sc; this.rs = p.rs; this.style = p.style; this.max = p.max_ticks;
    this.bar = 0.5 - p.h / 2; this.bv = 0; this.fish = 0.5; this.tgt = 0.5; this.spd = 0;
    this.timer = 0; this.prog = 0.3; this.t = 0; this.inside = false;
    this.top = 1 - this.h;
  }

  rnd() {
    this.s = (this.s * 1664525 + 1013904223) % 4294967296;
    return this.s / 4294967296;
  }

  retarget() {
    const u1 = this.rnd();
    const u2 = this.rnd();
    switch (this.style) {
      case 0: // steady
        this.tgt = 0.2 + u1 * 0.6;
        this.timer = Math.floor((90 + u2 * 60) * this.rs);
        this.spd = 0.015 * this.sc;
        break;
      case 1: // darter
        this.tgt = this.fish + (u1 - 0.5) * 0.5;
        if (this.tgt < 0.05) this.tgt = 0.05;
        if (this.tgt > 0.95) this.tgt = 0.95;
        this.timer = Math.floor((14 + u2 * 22) * this.rs);
        this.spd = 0.09 * this.sc;
        break;
      case 2: // bulldog
        this.tgt = u1 * u1 * 0.7;
        this.timer = Math.floor((40 + u2 * 50) * this.rs);
        this.spd = 0.035 * this.sc;
        break;
      case 3: // runner
        if (this.fish < 0.5) this.tgt = 0.75 + u1 * 0.2;
        else this.tgt = 0.05 + u1 * 0.2;
        this.timer = Math.floor((80 + u2 * 90) * this.rs);
        this.spd = 0.012 * this.sc;
        break;
      default: { // jumper
        const u3 = this.rnd();
        if (u1 < 0.3) {
          this.tgt = 0.85 + u2 * 0.13;
          this.timer = Math.floor((25 + u3 * 20) * this.rs);
          this.spd = 0.12 * this.sc;
        } else {
          this.tgt = 0.15 + u2 * 0.35;
          this.timer = Math.floor((50 + u3 * 60) * this.rs);
          this.spd = 0.02 * this.sc;
        }
      }
    }
  }

  // Advance one 1/60 s tick. Returns 'landed', 'escaped' or null.
  step(pressed) {
    if (pressed) this.bv = this.bv + 0.0011; else this.bv = this.bv - 0.0011;
    this.bv = this.bv * 0.93;
    this.bar = this.bar + this.bv;
    if (this.bar < 0) { this.bar = 0; this.bv = 0; }
    if (this.bar > this.top) { this.bar = this.top; this.bv = 0; }
    this.timer = this.timer - 1;
    if (this.timer <= 0) this.retarget();
    this.fish = this.fish + (this.tgt - this.fish) * this.spd;
    this.inside = this.fish >= this.bar && this.fish <= this.bar + this.h;
    if (this.inside) this.prog = this.prog + this.fill;
    else if (this.t >= 60) this.prog = this.prog - this.drain;
    this.t = this.t + 1;
    if (this.prog >= 1) return 'landed';
    if (this.prog <= 0) return 'escaped';
    if (this.t >= this.max) return 'escaped';
    return null;
  }
}

export function replay(seed, params, toggles) {
  const sim = new FightSim(seed, params);
  let pressed = false, ti = 0;
  for (let t = 0; t < params.max_ticks; t++) {
    while (ti < toggles.length && toggles[ti] <= t) { pressed = !pressed; ti++; }
    const r = sim.step(pressed);
    if (r) return { result: r, ticks: t + 1 };
  }
  return { result: 'escaped', ticks: params.max_ticks };
}
