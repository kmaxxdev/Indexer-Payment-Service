// Throwaway containers for integration tests. Every test using them is SKIPPED (not failed) when
// docker or the image is unavailable. Nothing here ever touches a compose project.
import { execFileSync, spawnSync } from 'node:child_process';
import net from 'node:net';

export function dockerSkip(image: string): string | false {
  const v = spawnSync('docker', ['version', '--format', '{{.Server.Version}}'], { encoding: 'utf8', timeout: 10_000 });
  if (v.status !== 0) return 'docker is not available';
  const i = spawnSync('docker', ['image', 'inspect', image], { encoding: 'utf8', timeout: 10_000 });
  if (i.status === 0) return false;
  const pull = spawnSync('docker', ['pull', '-q', image], { encoding: 'utf8', timeout: 180_000 });
  return pull.status === 0 ? false : `image ${image} is not available`;
}

export async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => {
      const port = (s.address() as net.AddressInfo).port;
      s.close(() => resolve(port));
    });
    s.on('error', reject);
  });
}

/** docker run --rm -d <args>; returns the container id. */
export function run(args: string[]): string {
  return execFileSync('docker', ['run', '--rm', '-d', '--label', 'indexer-hub-test=1', ...args], { encoding: 'utf8' }).trim();
}

export function stop(id: string): void {
  spawnSync('docker', ['rm', '-f', id], { encoding: 'utf8', timeout: 30_000 });
}

export function exec(id: string, cmd: string[]): string {
  return execFileSync('docker', ['exec', id, ...cmd], { encoding: 'utf8' });
}

export async function waitFor(fn: () => Promise<boolean>, ms = 20_000): Promise<void> {
  const t0 = Date.now();
  for (;;) {
    try {
      if (await fn()) return;
    } catch {
      /* not yet */
    }
    if (Date.now() - t0 > ms) throw new Error('container did not become ready');
    await new Promise((r) => setTimeout(r, 200));
  }
}
