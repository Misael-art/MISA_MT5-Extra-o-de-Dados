from hashlib import sha256
import numpy as np
import pytest

from mt5_extracao.laboratory import ultra_market as market, ultra_tick_flags as flags


def test_flag_map_bound_before_tester_including_repeated_timestamps(tmp_path):
    data=np.zeros(8200,dtype=market.TICK)
    data["flags"]=1026
    data["flags"][1]=2
    raw=data.tobytes()
    (tmp_path/"ticks.bin").write_bytes(raw)
    mask=flags.capture(tmp_path,market.TICK,lambda:None)
    manifest=dict(symbol="EURUSD",source=dict(mode="demo"),flag_map=mask,
                  coverage=dict(rows=len(data)),tick_sha256=sha256(raw).hexdigest())
    def proof(block,build=6410):
        tape=tmp_path/"event.bin"
        tape.write_bytes(block.tobytes())
        status=dict(terminal_build=build,account_margin_mode=2,status="diverged",quotes_exact=True,
                    changed_flag_bits={"0x400":2},observed_ticks=len(block),tape_sha256=sha256(tape.read_bytes()).hexdigest())
        return flags.recover(tmp_path,tape,manifest,status,market.TICK,lambda:None)
    data["flags"][[0,-1]]=2
    report=proof(data)
    assert report["restored"]==2 and report["reconstructed_sha256"]==manifest["tick_sha256"]
    assert not report["raw_identical"] and not report["economic_approval"]
    assert not proof(data,6411) and not proof(data[:-1])
    for key,value in (("flags",1026),("flags",4),("bid",1.1),("volume",1),("time_msc",1)):
        changed=data.copy()
        changed[key][1]=value
        assert not proof(changed)
    (tmp_path/"flags400.bin").write_bytes(bytes(len(data)))
    with pytest.raises(ValueError):
        proof(np.zeros_like(data))
