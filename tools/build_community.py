"""Embed the shared community workspace, then rebuild supported admin deliveries."""
from pathlib import Path
import re,subprocess,sys
ROOT=Path(__file__).resolve().parents[1];assets=ROOT/'website-downloads'
# One installation keeps future Community fixes current in existing cPanel admin.
block='\n<!-- NP_COMMUNITY -->\n<script src="https://nairapips-api.onrender.com/public/community-workspace.js"></script>\n<!-- /NP_COMMUNITY -->\n'
for name in ['admin_clean.html','admin_clean_cpanel.html']:
 p=assets/name;s=p.read_text();s=re.sub(r'\n?<!-- NP_COMMUNITY -->[\s\S]*?<!-- /NP_COMMUNITY -->\n?','',s)
 if 'data-mod="community"' not in s:
  s=s.replace('<button class="nav" data-mod="announcements"','<button class="nav" data-mod="community" onclick="setMod(\'community\')">💬 Community</button><button class="nav" data-mod="announcements"',1)
 if not re.search(r'community\s*:\s*\(\)',s):
  s,n=re.subn(r'(const renderers\s*=\s*\{)',r'\1community:()=>window.renderCommunity(),',s,count=1)
  if n!=1:raise RuntimeError('Admin module registry not found')
 p.write_text(s.rstrip()+'\n'+block)
subprocess.run([sys.executable,str(ROOT/'tools/build_market_strip.py')],cwd=ROOT,check=True)
