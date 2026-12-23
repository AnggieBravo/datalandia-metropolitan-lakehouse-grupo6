"""Extrae las lecturas de sensores de un tramo inicial del .tar de Array of Things.

data.csv.gz esta formado por varios bloques gzip concatenados; se descomprimen
los bloques completos y se descarta el ultimo (cortado por la descarga parcial).
"""
import sys
import tarfile
import zlib

src, dst = sys.argv[1], sys.argv[2]
with open(src, "rb") as f:
    offset = None
    try:
        for m in tarfile.open(fileobj=f, mode="r:"):
            if m.name.endswith("data.csv.gz"):
                offset = m.offset_data
                break
    except tarfile.ReadError:
        pass
    if offset is None:
        sys.exit("no se encontro data.csv.gz")
    f.seek(offset)
    buf = f.read()

rows = 0
with open(dst, "wb") as out:
    while buf:
        d = zlib.decompressobj(31)
        try:
            chunk = d.decompress(buf)
        except zlib.error:
            break
        if not d.eof:           # bloque incompleto: se guarda hasta la ultima linea entera
            chunk = chunk[: chunk.rfind(b"\n") + 1]
            out.write(chunk); rows += chunk.count(b"\n")
            break
        out.write(chunk); rows += chunk.count(b"\n")
        buf = d.unused_data
print(f"{rows:,} lineas escritas en {dst}")
