// One-line logs to stdout/stderr. Never pass secret values here.

export type Logger = {
  info(msg: string): void;
  warn(msg: string): void;
  error(msg: string): void;
};

function line(level: string, msg: string): string {
  return `${new Date().toISOString()} ${level} ${msg}`;
}

export const consoleLogger: Logger = {
  info: (m) => console.log(line('INFO ', m)),
  warn: (m) => console.warn(line('WARN ', m)),
  error: (m) => console.error(line('ERROR', m)),
};

export const silentLogger: Logger = { info: () => {}, warn: () => {}, error: () => {} };
