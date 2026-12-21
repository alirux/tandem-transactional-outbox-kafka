import re,sys
from pathlib import Path
ROOT = Path(__file__).resolve().parents[4]
src=open(ROOT / 'libs/tandem-jdbc/src/main/java/com/codingful/tandem/jdbc/JdbcOutboxStore.java').read()
cols=open(ROOT / 'libs/tandem-jdbc/src/main/java/com/codingful/tandem/jdbc/OutboxRowMapper.java').read()
def const(text,name):
    m=re.search(r'static final String '+name+r'\s*=(.*?);\n',text,re.S)
    body=m.group(1)
    out=''
    for tok in re.findall(r'"((?:[^"\\]|\\.)*)"|(\b[A-Za-z_.]+\b)',body):
        if tok[0] or tok[0]=='' and not tok[1]:
            out+=tok[0]
        elif tok[1]=='OutboxRowMapper.COLUMNS': out+=const(cols,'COLUMNS')
        elif tok[1]=='RUN_TAIL': out+=const(text,'RUN_TAIL')
    return out
def param(sql, vals):
    i=iter(vals)
    return re.sub(r'\?', lambda m: next(i), sql)
name=sys.argv[1]; vals=sys.argv[2:]
print(param(const(src,name),vals))
