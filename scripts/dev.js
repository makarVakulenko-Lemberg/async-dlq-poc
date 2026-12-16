import { spawn } from 'node:child_process';

const server = spawn(process.execPath, ['src/server.js'], { stdio: 'inherit' });
const client = spawn('npm run dev --prefix client', {
  stdio: 'inherit',
  shell: true,
});

function shutdown() {
  server.kill();
  client.kill();
  process.exit(0);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

server.on('exit', (code) => {
  if (code) {
    client.kill();
    process.exit(code);
  }
});
