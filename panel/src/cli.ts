// `hub` CLI (inside the panel container: docker exec -it <panel> hub …). Users exist only through it.

import { Users } from './server/auth.ts';
import { dbPathFromEnv } from './server/config.ts';
import { audit, openDb } from './server/db.ts';

const USAGE = `usage:
  hub user add <login>       create a user, print a generated password once
  hub user reset <login>     set a new generated password (ends the user's sessions)
  hub user list              list users
  hub user disable <login>   block logins (ends sessions)
  hub user enable <login>
  hub user delete <login>
  hub sessions revoke <login>  end every session of the user

env: HUB_DB_PATH (default /data/hub.db)`;

export async function run(argv: string[], out: (s: string) => void = console.log): Promise<number> {
  const [group, cmd, login] = argv;
  if (!group || group === '-h' || group === '--help' || group === 'help') {
    out(USAGE);
    return group ? 0 : 1;
  }
  const db = openDb(dbPathFromEnv());
  const users = new Users(db);
  const act = (action: string, target: string, detail?: unknown) => audit(db, { actor: 'cli', ip: null, action, target, detail });
  try {
    if (group === 'user' && cmd === 'list') {
      const list = users.list();
      if (!list.length) out('no users');
      for (const u of list)
        out(`${u.login.padEnd(24)} ${u.disabled ? 'disabled' : 'active  '} created ${u.createdAt ?? '-'}  last login ${u.lastLoginAt ?? '-'}  sessions ${u.sessions}`);
      return 0;
    }
    if (!login) {
      out(USAGE);
      return 1;
    }
    if (group === 'user') {
      switch (cmd) {
        case 'add': {
          const pw = await users.add(login);
          act('user.add', login);
          out(`user ${login} created. Password (shown once):\n${pw}`);
          return 0;
        }
        case 'reset': {
          const pw = await users.reset(login);
          act('user.reset', login);
          out(`new password for ${login} (shown once):\n${pw}`);
          return 0;
        }
        case 'disable':
          users.setDisabled(login, true);
          act('user.disable', login);
          out(`user ${login} disabled`);
          return 0;
        case 'enable':
          users.setDisabled(login, false);
          act('user.enable', login);
          out(`user ${login} enabled`);
          return 0;
        case 'delete':
          users.delete(login);
          act('user.delete', login);
          out(`user ${login} deleted`);
          return 0;
      }
    }
    if (group === 'sessions' && cmd === 'revoke') {
      const n = users.revokeSessions(login);
      act('user.revoke', login, { sessions: n });
      out(`${n} session(s) of ${login} revoked`);
      return 0;
    }
    out(USAGE);
    return 1;
  } catch (e) {
    out(`error: ${(e as Error).message}`);
    return 1;
  } finally {
    db.close();
  }
}

if (import.meta.main) {
  run(process.argv.slice(2)).then((code) => process.exit(code));
}
