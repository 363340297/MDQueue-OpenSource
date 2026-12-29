"""Offline checks of the shipped entry points."""
import json, sys, unittest, uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
import node, pilot

class Release(unittest.TestCase):
    def test_config(self):
        cfg=dict(node='single',cluster='cluster',users=dict(a=21001,b=21002,ctl=21003),lead='b',
                 run=str(uuid.uuid4()),gmx='/opt/gromacs/bin/gmx',pin='0'*64,image='a'*64,
                 enabled=True,limits=dict(node.c.HARD),minutes=8)
        node.validate(cfg)
        for n in (2,4):
            small=dict(cfg,minutes=20,ordinary_threads=n,limits=dict(node.c.ORDINARY))
            node.validate(small)
            for extra in (dict(research=None),dict(research=False),
                          dict(gpu_trial={}),dict(dedicated_gpu={}),dict(gpus=1),
                          dict(minutes=61),dict(ordinary_threads=8),
                          dict(limits=dict(node.c.ORDINARY,atoms=32802)),dict(gpu=1)):
                with self.assertRaises(ValueError):
                    node.validate(dict(small,**extra))
    def test_research_is_still_cpu_only(self):
        c=dict(node="single",cluster="cluster",users=dict(a=21001,b=21002,ctl=21003),lead="b",
               run=str(uuid.uuid4()),gmx="/opt/gromacs/bin/gmx",pin="0"*64,image="a"*64,
               enabled=False,ordinary_threads=4,minutes=60,
               limits=dict(atoms=32802,steps=100000,atom_steps=3280200000,jobs=1),
               research=dict(file_mib=256,task_mib=2048,volume_mib=8192))
        node.validate(c)
        for key in ("gpu","gpus","gpu_trial","dedicated_gpu"):
            with self.assertRaises(ValueError):node.validate(dict(c,**{key:1}))

    def test_trial_disabled(self):
        with self.assertRaises(PermissionError):pilot.guard()
        self.assertFalse(hasattr(pilot,'main'))
        self.assertFalse(hasattr(node.b,'main'))
