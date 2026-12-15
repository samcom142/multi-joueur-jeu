# Assemble src/ en un seul fichier index.html autonome.
import re, pathlib
root = pathlib.Path(__file__).parent
html = (root / 'src/index.html').read_text()
def inline(m):
    js = (root / 'src' / m.group(1)).read_text().replace('</script', '<\\/script')
    return '<script>\n' + js + '\n</script>'
out = re.sub(r'<script src="([^"]+)"></script>', inline, html)
(root / 'index.html').write_text(out)
print('index.html', len(out), 'octets')
