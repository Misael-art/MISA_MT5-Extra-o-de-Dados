"""Reconstrução reversível das flags de origem em diagnóstico DEMO, sem tocar a fita observada."""
from hashlib import sha256
from pathlib import Path

import numpy as np

BIT=0x400
SCHEMA="mt5x-flags-by-ordinal/1"


def capture(folder, dtype, check):
    """Congela a presença do bit por ordinal antes de lançar o terminal."""
    source=Path(folder)
    checksum=sha256()
    with (source/"ticks.bin").open("rb") as raw,(source/"flags400.bin").open("xb") as out:
        while block:=raw.read(8192*dtype.itemsize):
            check()
            mask=((np.frombuffer(block,dtype=dtype)["flags"] & BIT)!=0).astype("u1").tobytes()
            if out.write(mask)!=len(mask):
                raise OSError("Registro parcial da máscara de origem.")
            checksum.update(mask)
    return dict(schema=SCHEMA,sha256=checksum.hexdigest(),bit=BIT)


def recover(source, tape, manifest, report, dtype, check):
    """Aceita apenas a perda unidirecional do bit. A prova bruta é imutável."""
    profile=manifest.get("flag_map")
    rows=manifest["coverage"]["rows"]
    if (not profile or manifest["symbol"] not in ("EURUSD","GBPUSD") or
            manifest["source"]["mode"]!="demo" or report["terminal_build"]!=6410 or
            report["account_margin_mode"]!=2 or report["status"]!="diverged" or
            not report["quotes_exact"] or set(report["changed_flag_bits"])!={"0x400"} or
            report["observed_ticks"]!=rows):
        return None
    flags=Path(source)/"flags400.bin"
    if (flags.is_symlink() or not flags.is_file() or flags.stat().st_size!=rows or
            profile.get("schema")!=SCHEMA or profile.get("bit")!=BIT):
        raise ValueError("Máscara de flags incompleta ou incompatível.")
    raw,sidecar,result=sha256(),sha256(),sha256()
    changed=0
    with flags.open("rb") as saved,Path(tape).open("rb") as stream:
        for offset in range(0,rows,8192):
            check()
            count=min(rows-offset,8192)
            block=stream.read(count*dtype.itemsize)
            mask=saved.read(count)
            if len(mask)!=count or len(block)!=count*dtype.itemsize:
                raise ValueError("A fita mudou durante a reconstrução.")
            raw.update(block)
            sidecar.update(mask)
            data=np.frombuffer(block,dtype=dtype).copy()
            bits=np.frombuffer(mask,dtype="u1")
            present=(data["flags"] & BIT)!=0
            if np.any(bits>1) or np.any(present & (bits==0)):
                return None
            changed+=int(np.count_nonzero((bits==1)&~present))
            data["flags"] |= bits.astype("<u4")*BIT
            result.update(data.tobytes())
        if saved.read(1) or stream.read(1):
            raise ValueError("Cobertura excedente da fita.")
    if sidecar.hexdigest()!=profile["sha256"] or raw.hexdigest()!=report["tape_sha256"]:
        raise ValueError("Mudança da máscara ou da fita observada.")
    if (result.hexdigest()!=manifest["tick_sha256"] or
            changed!=report["changed_flag_bits"]["0x400"] or changed<=0):
        return None
    return dict(schema=SCHEMA,reconstructed_sha256=result.hexdigest(),mask_sha256=sidecar.hexdigest(),
                restored=changed,raw_identical=False,economic_approval=False,activation_authorized=False)
