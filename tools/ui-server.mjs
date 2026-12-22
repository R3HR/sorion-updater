// Lokaler Server fuer sorion-ui, verhaelt sich wie GitHub Pages: /ladder liefert ladder.html.
// (python -m http.server kann das nicht, dort laufen die kurzen Adressen ins Leere.)
//   node tools/ui-server.mjs [Port] [Ordner]
import { createServer } from 'node:http';
import { readFile, stat } from 'node:fs/promises';
import { join, normalize, extname, sep } from 'node:path';
const port = Number(process.argv[2] ?? 8790), root = normalize(process.argv[3] ?? 'C:/craft-log/sorion-ui');
const TYP = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css', '.png': 'image/png', '.svg': 'image/svg+xml', '.woff2': 'font/woff2', '.xml': 'application/xml', '.txt': 'text/plain; charset=utf-8' };
const istDatei = p => stat(p).then(s => s.isFile(), () => false);
createServer(async (req, res) => {
  try {
    const pfad = decodeURIComponent(new URL(req.url, 'http://x').pathname);
    let p = normalize(join(root, pfad.endsWith('/') ? pfad + 'index.html' : pfad));
    if (!p.startsWith(root + sep) || pfad.includes('/.')) { res.writeHead(404); return res.end('404'); }
    if (!(await istDatei(p)) && !extname(p)) p += '.html';
    if (!(await istDatei(p))) { res.writeHead(404); return res.end('404'); }
    res.writeHead(200, { 'Content-Type': TYP[extname(p)] ?? 'application/octet-stream', 'Cache-Control': 'no-store' });
    res.end(await readFile(p));
  } catch { res.writeHead(400); res.end('400'); }
}).listen(port, '127.0.0.1', () => console.log(`http://localhost:${port} -> ${root}`));
