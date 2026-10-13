// A minimal Docker Engine API client over the unix socket (no dependencies).

import http from 'node:http';

export type ContainerListItem = {
  Id: string;
  Names: string[];
  Image: string;
  State: string;
  Status: string;
  Created: number;
  Labels: Record<string, string>;
};

export type ExecResult = { stdout: string; stderr: string; exitCode: number | null };
export type Stats = { cpuPct: number; memBytes: number; memLimit: number };

/** What the rest of the panel needs from Docker (a fake implements it in tests). */
export interface DockerApi {
  listContainers(labelFilters: string[]): Promise<ContainerListItem[]>;
  inspect(id: string): Promise<ContainerInspect>;
  start(id: string): Promise<void>;
  stop(id: string, timeoutS: number): Promise<void>;
  restart(id: string, timeoutS: number): Promise<void>;
  exec(id: string, cmd: string[], timeoutMs?: number): Promise<ExecResult>;
  logs(id: string, tail: number, tty: boolean): Promise<string[]>;
  stats(id: string): Promise<Stats>;
}

export type ContainerInspect = {
  Id: string;
  Name: string;
  Created: string;
  RestartCount: number;
  State: { Status: string; Running: boolean; StartedAt: string; FinishedAt: string; ExitCode: number; Health?: { Status: string } };
  Config: { Image: string; Env: string[] | null; Labels: Record<string, string> | null; Tty: boolean };
  NetworkSettings?: { Networks?: Record<string, { IPAddress?: string; GlobalIPv6Address?: string }> | null };
};

/** Every address the container has on its networks. */
export function containerIps(ins: ContainerInspect | null | undefined): string[] {
  const out: string[] = [];
  for (const n of Object.values(ins?.NetworkSettings?.Networks ?? {})) {
    if (n?.IPAddress) out.push(n.IPAddress);
    if (n?.GlobalIPv6Address) out.push(n.GlobalIPv6Address.toLowerCase());
  }
  return out;
}

export class DockerError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

const MAX_BODY = 16 * 1024 * 1024;

type Resp = { status: number; body: Buffer };

/** Split Docker's multiplexed stream (8-byte headers: type, 0, 0, 0, uint32 BE size). */
export function demux(buf: Buffer): { stdout: Buffer; stderr: Buffer } {
  const out: Buffer[] = [];
  const err: Buffer[] = [];
  let i = 0;
  while (i + 8 <= buf.length) {
    const type = buf[i]!;
    const size = buf.readUInt32BE(i + 4);
    const start = i + 8;
    const end = Math.min(start + size, buf.length);
    if (type === 2) err.push(buf.subarray(start, end));
    else out.push(buf.subarray(start, end));
    i = end;
  }
  return { stdout: Buffer.concat(out), stderr: Buffer.concat(err) };
}

/** CPU % the way `docker stats` computes it. */
export function cpuPercent(s: any): number {
  const cpu = s?.cpu_stats;
  const pre = s?.precpu_stats;
  if (!cpu || !pre) return 0;
  const cpuDelta = (cpu.cpu_usage?.total_usage ?? 0) - (pre.cpu_usage?.total_usage ?? 0);
  const sysDelta = (cpu.system_cpu_usage ?? 0) - (pre.system_cpu_usage ?? 0);
  const online = cpu.online_cpus || cpu.cpu_usage?.percpu_usage?.length || 1;
  if (cpuDelta <= 0 || sysDelta <= 0) return 0;
  return Math.round((cpuDelta / sysDelta) * online * 100 * 100) / 100;
}

/**
 * Memory in use without the page cache. `docker stats` only takes the inactive cache off, so a
 * container that reads a big database (the TRON node: ~24 GB of LevelDB files next to a 32 GB heap)
 * shows its limit as full while the kernel can drop the cache at any time. cgroup v2 counts the
 * cache as `file`, v1 as `total_cache` / `cache`.
 */
export function memUsage(s: any): { memBytes: number; memLimit: number } {
  const m = s?.memory_stats ?? {};
  const usage = Number(m.usage ?? 0);
  const st = m.stats ?? {};
  const cache = Number(st.file ?? st.total_cache ?? st.cache ?? st.inactive_file ?? st.total_inactive_file ?? 0);
  return { memBytes: Math.max(0, usage - (cache < usage ? cache : 0)), memLimit: Number(m.limit ?? 0) };
}

export class DockerClient implements DockerApi {
  private readonly socketPath: string;
  constructor(socketPath: string) {
    this.socketPath = socketPath;
  }

  private request(method: string, path: string, opts: { body?: unknown; timeoutMs?: number; okStatus?: number[] } = {}): Promise<Resp> {
    const timeoutMs = opts.timeoutMs ?? 30_000;
    return new Promise((resolve, reject) => {
      const payload = opts.body === undefined ? undefined : Buffer.from(JSON.stringify(opts.body));
      const req = http.request(
        {
          socketPath: this.socketPath,
          method,
          path,
          headers: { Host: 'docker', ...(payload ? { 'Content-Type': 'application/json', 'Content-Length': payload.length } : {}) },
        },
        (res) => {
          const chunks: Buffer[] = [];
          let size = 0;
          res.on('data', (c: Buffer) => {
            size += c.length;
            if (size > MAX_BODY) {
              req.destroy(new DockerError(502, 'docker response too large'));
              return;
            }
            chunks.push(c);
          });
          res.on('end', () => {
            const body = Buffer.concat(chunks);
            const status = res.statusCode ?? 0;
            const ok = opts.okStatus ?? [200, 201, 204, 304];
            if (!ok.includes(status)) {
              let msg = body.toString('utf8').slice(0, 500);
              try {
                msg = (JSON.parse(msg) as { message?: string }).message ?? msg;
              } catch {
                /* plain text */
              }
              reject(new DockerError(status, `docker ${method} ${path.split('?')[0]}: ${status} ${msg}`));
              return;
            }
            resolve({ status, body });
          });
          res.on('error', reject);
        },
      );
      req.setTimeout(timeoutMs, () => req.destroy(new DockerError(504, `docker ${method} ${path.split('?')[0]}: timed out after ${timeoutMs} ms`)));
      req.on('error', (e) => reject(e instanceof DockerError ? e : new DockerError(503, `docker: ${e.message}`)));
      if (payload) req.write(payload);
      req.end();
    });
  }

  private async json<T>(method: string, path: string, opts: { body?: unknown; timeoutMs?: number } = {}): Promise<T> {
    const r = await this.request(method, path, opts);
    return (r.body.length ? JSON.parse(r.body.toString('utf8')) : null) as T;
  }

  async listContainers(labelFilters: string[]): Promise<ContainerListItem[]> {
    const filters = encodeURIComponent(JSON.stringify({ label: labelFilters }));
    return this.json<ContainerListItem[]>('GET', `/containers/json?all=1&filters=${filters}`);
  }

  async inspect(id: string): Promise<ContainerInspect> {
    return this.json<ContainerInspect>('GET', `/containers/${encodeURIComponent(id)}/json`);
  }

  async start(id: string): Promise<void> {
    await this.request('POST', `/containers/${encodeURIComponent(id)}/start`);
  }

  async stop(id: string, timeoutS: number): Promise<void> {
    await this.request('POST', `/containers/${encodeURIComponent(id)}/stop?t=${timeoutS}`, { timeoutMs: (timeoutS + 30) * 1000 });
  }

  async restart(id: string, timeoutS: number): Promise<void> {
    await this.request('POST', `/containers/${encodeURIComponent(id)}/restart?t=${timeoutS}`, { timeoutMs: (timeoutS + 60) * 1000 });
  }

  async exec(id: string, cmd: string[], timeoutMs = 60_000): Promise<ExecResult> {
    const created = await this.json<{ Id: string }>('POST', `/containers/${encodeURIComponent(id)}/exec`, {
      body: { AttachStdout: true, AttachStderr: true, AttachStdin: false, Tty: false, Cmd: cmd },
    });
    const r = await this.request('POST', `/exec/${created.Id}/start`, { body: { Detach: false, Tty: false }, timeoutMs });
    const { stdout, stderr } = demux(r.body);
    // the stream can end a moment before Docker records the exit: poll for up to ~2 s
    let info = await this.json<{ ExitCode: number | null; Running: boolean }>('GET', `/exec/${created.Id}/json`);
    for (let i = 0; info.Running && i < 20; i++) {
      await new Promise((r) => setTimeout(r, 100));
      info = await this.json<{ ExitCode: number | null; Running: boolean }>('GET', `/exec/${created.Id}/json`);
    }
    return { stdout: stdout.toString('utf8'), stderr: stderr.toString('utf8'), exitCode: info.Running ? null : info.ExitCode };
  }

  async logs(id: string, tail: number, tty: boolean): Promise<string[]> {
    const r = await this.request('GET', `/containers/${encodeURIComponent(id)}/logs?stdout=1&stderr=1&timestamps=1&tail=${tail}`);
    const text = tty ? r.body.toString('utf8') : (() => {
      // keep stdout/stderr interleaved in order: demux frame by frame
      const parts: string[] = [];
      let i = 0;
      const b = r.body;
      while (i + 8 <= b.length) {
        const size = b.readUInt32BE(i + 4);
        parts.push(b.subarray(i + 8, Math.min(i + 8 + size, b.length)).toString('utf8'));
        i += 8 + size;
      }
      return parts.join('');
    })();
    const lines = text.split('\n');
    if (lines.at(-1) === '') lines.pop();
    return lines.map((l) => l.replace(/\r$/, ''));
  }

  async stats(id: string): Promise<Stats> {
    const s = await this.json<any>('GET', `/containers/${encodeURIComponent(id)}/stats?stream=false`, { timeoutMs: 20_000 });
    return { cpuPct: cpuPercent(s), ...memUsage(s) };
  }
}
