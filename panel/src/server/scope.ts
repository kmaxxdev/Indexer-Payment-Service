// Container access bounded to the panel's own compose project and to registry ids. Every Docker
// action of the panel goes through here.

import os from 'node:os';
import { getComponent, type ComponentDef } from './components.ts';
import type { ContainerInspect, ContainerListItem, DockerApi, ExecResult, Stats } from './docker.ts';
import { HttpError } from './errors.ts';
import type { Logger } from './log.ts';

export const PROJECT_LABEL = 'com.docker.compose.project';
export const SERVICE_LABEL = 'com.docker.compose.service';
export const ONEOFF_LABEL = 'com.docker.compose.oneoff';

export class Scope {
  readonly docker: DockerApi;
  private readonly log: Logger;
  project: string | null;
  private readonly explicit: boolean;

  constructor(docker: DockerApi, project: string | null, log: Logger) {
    this.docker = docker;
    this.project = project;
    this.explicit = project !== null;
    this.log = log;
  }

  /** HUB_PROJECT, else the compose project label of the panel's own container (id = hostname). */
  async detectProject(): Promise<string | null> {
    if (this.explicit) {
      this.log.info(`compose project: ${this.project} (HUB_PROJECT)`);
      return this.project;
    }
    try {
      const self = await this.docker.inspect(os.hostname());
      const p = self.Config.Labels?.[PROJECT_LABEL] ?? null;
      if (!p) throw new Error(`container ${os.hostname()} has no ${PROJECT_LABEL} label`);
      this.project = p;
      this.log.info(`compose project: ${p} (from the panel's own container labels)`);
    } catch (e) {
      this.project = null;
      this.log.warn(
        `cannot tell the compose project (${(e as Error).message}); set HUB_PROJECT. Until then the panel acts on NO containers.`,
      );
    }
    return this.project;
  }

  /** Containers of the project by service: the running one first, else the newest. */
  async containers(): Promise<Map<string, ContainerListItem>> {
    const out = new Map<string, ContainerListItem>();
    if (!this.project) return out;
    const list = await this.docker.listContainers([`${PROJECT_LABEL}=${this.project}`]);
    const rank = (c: ContainerListItem) => (c.State === 'running' ? 2 : c.State === 'restarting' ? 1 : 0);
    for (const c of list) {
      if (c.Labels?.[PROJECT_LABEL] !== this.project) continue; // belt and braces
      if (c.Labels?.[ONEOFF_LABEL]?.toLowerCase() === 'true') continue; // `compose run` containers
      const svc = c.Labels?.[SERVICE_LABEL];
      if (!svc) continue;
      const prev = out.get(svc);
      if (!prev || rank(c) > rank(prev) || (rank(c) === rank(prev) && c.Created > prev.Created)) out.set(svc, c);
    }
    return out;
  }

  def(id: string): ComponentDef {
    const def = getComponent(id);
    if (!def) throw new HttpError(404, 'unknown_component', `unknown component ${JSON.stringify(id)}`);
    return def;
  }

  /** The component's container, or an HttpError (unknown id / no project / no container). */
  async resolve(id: string): Promise<{ def: ComponentDef; container: ContainerListItem }> {
    const def = this.def(id);
    if (!this.project) throw new HttpError(503, 'no_project', 'the panel does not know its compose project (set HUB_PROJECT)');
    const c = (await this.containers()).get(def.service);
    if (!c) throw new HttpError(409, 'no_container', `no container for service ${def.service} in project ${this.project}`);
    return { def, container: c };
  }

  async inspect(id: string): Promise<ContainerInspect> {
    const { container } = await this.resolve(id);
    return this.docker.inspect(container.Id);
  }

  async start(id: string): Promise<void> {
    const { container } = await this.resolve(id);
    await this.docker.start(container.Id);
  }

  async stop(id: string): Promise<void> {
    const { def, container } = await this.resolve(id);
    await this.docker.stop(container.Id, def.stopTimeoutS);
  }

  async restart(id: string): Promise<void> {
    const { def, container } = await this.resolve(id);
    await this.docker.restart(container.Id, def.stopTimeoutS);
  }

  async exec(id: string, cmd: string[], timeoutMs?: number): Promise<ExecResult> {
    const { container } = await this.resolve(id);
    if (container.State !== 'running') throw new HttpError(409, 'not_running', `${id} is not running`);
    return this.docker.exec(container.Id, cmd, timeoutMs);
  }

  async logs(id: string, tail: number): Promise<string[]> {
    const { container } = await this.resolve(id);
    const ins = await this.docker.inspect(container.Id);
    return this.docker.logs(container.Id, tail, !!ins.Config.Tty);
  }

  async stats(id: string): Promise<Stats> {
    const { container } = await this.resolve(id);
    return this.docker.stats(container.Id);
  }
}
