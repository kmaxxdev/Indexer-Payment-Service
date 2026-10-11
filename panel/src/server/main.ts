// Panel entry point: config, DB, Docker scope, pollers, edge push, the two HTTP servers.

import { readFileSync } from 'node:fs';
import path from 'node:path';
import { serve } from '@hono/node-server';
import { createApp, createInternalApp } from './api.ts';
import { Users } from './auth.ts';
import { appRoot, ConfigError, loadConfig } from './config.ts';
import { checkMasterKey, openDb, pruneAudit } from './db.ts';
import { DockerClient } from './docker.ts';
import { Alerter } from './alerts.ts';
import { Dragonfly } from './dragonfly.ts';
import { HealthService } from './health.ts';
import { StreamAdmin } from './streams.ts';
import { ProjectDb } from './projectdb.ts';
import { ProjectService } from './projects.ts';
import { Recorder, RedisDepositSource } from './recorder.ts';
import { Hub } from './hub.ts';
import { consoleLogger as log } from './log.ts';
import { EdgeService } from './routes.ts';
import { Scope } from './scope.ts';
import { StateStore } from './state.ts';

function version(): string {
  try {
    return (JSON.parse(readFileSync(path.join(appRoot(), 'package.json'), 'utf8')) as { version: string }).version;
  } catch {
    return '0.0.0';
  }
}

async function main(): Promise<void> {
  let cfg;
  try {
    cfg = loadConfig(process.env, version());
  } catch (e) {
    if (e instanceof ConfigError) {
      log.error(`config: ${e.message}`);
      process.exit(2);
    }
    throw e;
  }
  const db = openDb(cfg.dbPath);
  const keyCheck = checkMasterKey(db, cfg.masterKey);
  if (keyCheck === 'mismatch') {
    log.error(
      `config: HUB_MASTER_KEY does not match the key this database (${cfg.dbPath}) was created with. ` +
        'Restore the original key; the stored secrets cannot be read with another one. Refusing to start.',
    );
    db.close();
    process.exit(2);
  }
  if (keyCheck === 'created') log.info('master key check stored (HUB_MASTER_KEY must never change from now on)');
  const pruned = pruneAudit(db);
  if (pruned) log.info(`audit: pruned ${pruned} old row(s)`);
  setInterval(() => {
    try {
      pruneAudit(db);
    } catch (e) {
      log.warn(`audit prune: ${(e as Error).message}`);
    }
  }, 86400_000).unref();
  const users = new Users(db);
  const state = new StateStore(db, cfg.masterKey, log);
  const scope = new Scope(new DockerClient(cfg.dockerSocket), cfg.project, log);
  await scope.detectProject();
  const hub = new Hub({ db, scope, state, log, version: cfg.version });
  const dragonfly = new Dragonfly(cfg.dragonflyUrl, log);
  const projects = new ProjectService({ db, masterKey: cfg.masterKey, log, acl: dragonfly });
  const projectDb = new ProjectDb(log);
  projects.lastStart = (id) => hub.startedAt(id);
  projects.pools = projectDb;
  hub.tenants = projects;
  const recorder = new Recorder(db, new RedisDepositSource(cfg.dragonflyUrl, cfg.depositsStream, log), log, [cfg.dragonflyUrl]);
  const edge = new EdgeService(db, cfg, log);
  const streams = new StreamAdmin(cfg.dragonflyUrl, log);
  const health = new HealthService({ db, hub, projects, projectDb, streams, log });
  const alerter = cfg.telegram
    ? new Alerter({
        db,
        log,
        token: cfg.telegram.token,
        chatId: cfg.telegram.chatId,
        panelUrl: cfg.publicHost ? `https://${cfg.publicHost}/${cfg.panelMask ? `${cfg.panelMask}/` : ''}` : null,
        health: () => health.health(),
      })
    : null;
  const seeded = edge.seedDefaults();
  if (seeded) log.info(`edge: seeded ${seeded} default route(s)`);
  if (users.list().length === 0) log.warn('no users yet: create one with `docker exec -it <panel> hub user add <login>`');

  const internal = serve({ fetch: createInternalApp({ cfg, hub, log }).fetch, port: cfg.internalPort, hostname: cfg.host }, (i) =>
    log.info(`internal API on :${i.port}`),
  );
  const pub = serve({ fetch: createApp({ cfg, db, hub, edge, users, log, projects, projectDb, recorder, health }).fetch, port: cfg.port, hostname: cfg.host }, (i) =>
    log.info(`panel ${cfg.version} on :${i.port} (web ${cfg.webDir}; ${cfg.panelMask ? `under the admin mask, decoy ${cfg.maskDecoy}` : 'at /, no admin mask'})`),
  );

  let stopped = false;
  hub.start();
  void edge.pushOnStart(() => stopped);
  void projects.reconcileOnStart(() => stopped);
  recorder.start();
  if (alerter) {
    alerter.start();
    log.info('telegram alerts on');
  }

  const shutdown = (sig: string) => {
    if (stopped) return;
    stopped = true;
    log.info(`${sig}: shutting down`);
    hub.stop();
    void recorder.stop();
    alerter?.stop();
    streams.close();
    dragonfly.close();
    void projectDb.closeAll();
    pub.close();
    internal.close();
    setTimeout(() => {
      db.close();
      process.exit(0);
    }, 500).unref();
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

main().catch((e) => {
  log.error(`fatal: ${(e as Error).stack ?? e}`);
  process.exit(1);
});
