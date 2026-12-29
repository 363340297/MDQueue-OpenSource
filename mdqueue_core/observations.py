"""Pure, privacy-minimized runtime matching and current-stage ETA.

Derived from the formal MDQueue runtime normalization/attachment and
Estimates logic. No database integration, process scanning, network,
scheduler commands or site-specific workflow dependencies. An authenticated
worker must provide verified observations; a client cannot establish job
ownership merely by asserting these fields.
"""
from dataclasses import dataclass
from datetime import datetime,timezone
import math
import re
from statistics import median
from threading import Lock

STAGES={"em","nvt","npt","md","production","warm","hold"}
STATES={"running","paused","unknown","exited"}
MAX_AGE=300


def finite(value,low=0,high=1e15):
    return value if type(value) in (int,float) and low<=value<=high and math.isfinite(value) else None


def timestamp(value):
    try:
        d=datetime.fromisoformat(value)
        return d.timestamp() if d.tzinfo is not None else None
    except (TypeError,ValueError,OverflowError,OSError):
        return None


def fresh(value,now):
    t=timestamp(value)
    return t is not None and -30<=now-t<=MAX_AGE


def valid_id(value,pattern):
    return type(value) is str and re.fullmatch(pattern,value) is not None


@dataclass(frozen=True)
class JobBinding:
    # These are trusted, server-side binding fields, not user input.
    owner_id: str
    cluster: str
    uid: int
    native_id: str
    epoch: int
    workdir_digest: str

    def validate(self):
        if not (valid_id(self.owner_id,r"[0-9a-f]{32}")
                and valid_id(self.cluster,r"[A-Za-z0-9_-]{1,64}")
                and type(self.uid) is int and 0<self.uid<=2**32-1
                and valid_id(self.native_id,r"[1-9][0-9]{0,19}")
                and type(self.epoch) is int and self.epoch>=1
                and valid_id(self.workdir_digest,r"[0-9a-f]{64}")):
            raise ValueError("Invalid trusted job binding")


def normalize_clock(raw):
    if type(raw) is not dict:
        return None
    step,initial,target=(raw.get(k) for k in ("step","initial_step","target_step"))
    dt=finite(raw.get("dt_ps"),1e-12,1e6)
    sim_time=finite(raw.get("time_ps"),-1e12,1e12)
    valid=(all(type(v) is int and 0<=v<=2**53 for v in (step,initial,target))
           and initial<=step<=target and initial<target and dt is not None)
    return {"clock_valid":bool(valid),"step":step if type(step) is int and 0<=step<=2**53 else None,
            "initial_step":initial if valid else None,"target_step":target if valid else None,
            "dt_ps":dt if valid else None,"time_ps":sim_time,
            "percent":round(100*(step-initial)/(target-initial),2) if valid else None}


def _match_frame(binding,frame,now):
    if (type(frame) is not dict or type(frame.get("schema")) is not int or frame.get("schema")!=1
            or frame.get("cluster")!=binding.cluster
            or type(frame.get("collector_uid")) is not int
            or frame["collector_uid"]!=binding.uid or frame.get("error")
            or not fresh(frame.get("observed_at"),now)):
        return "UNAVAILABLE",None
    runs=frame.get("runs")
    if type(runs) is not list or len(runs)>128:
        return "UNAVAILABLE",None
    matches=[]
    for r in runs:
        if type(r) is not dict:
            continue
        if (r.get("native_id")==binding.native_id and type(r.get("uid")) is int
                and r["uid"]==binding.uid and type(r.get("epoch")) is int
                and r["epoch"]==binding.epoch and r.get("in_slurm") is True
                and r.get("workdir_digest")==binding.workdir_digest):
            matches.append(r)
    if len(matches)!=1:
        return ("AMBIGUOUS" if len(matches)>1 else "UNMATCHED"),None
    r=matches[0]
    if (type(r.get("pid")) is not int or r["pid"]<=0
            or not valid_id(r.get("birth"),r"[0-9]{1,24}")
            or not valid_id(r.get("stage_id"),r"[A-Za-z0-9_-]{1,64}")):
        return "UNAVAILABLE",None
    # Strict allowlist result; raw names, paths, arguments and logs never
    # return to a public view, nor does the process identity/fingerprint.
    return "MATCHED",r


class StageEstimates:
    def __init__(self):
        self.samples={}
        self.lock=Lock()

    @staticmethod
    def _out(reason,status="UNAVAILABLE",**extra):
        return {"status":status,"reason":reason,"scope":"current_stage",
                "remaining_seconds":None,"finish_at":None,"ns_per_day":None,**extra}

    def calculate(self,binding,run,progress,now):
        if run.get("state")!="running" or run.get("readable") is not True:
            return self._out("PROCESS_OR_LOG_UNAVAILABLE")
        if not fresh(run.get("modified_at"),now):
            return self._out("LOG_STALE")
        if not progress or not progress["clock_valid"]:
            return self._out("CLOCK_UNVERIFIED")
        if progress["step"]==progress["target_step"]:
            return self._out("TARGET_OBSERVED_AWAIT_EXIT")
        if type(run.get("stage")) is not str or run.get("stage") not in STAGES-{"em","hold"}:
            return self._out("STAGE_RATE_UNAVAILABLE")
        modified=timestamp(run["modified_at"])
        native=timestamp(run.get("native_finish_at"))
        if native is not None and now<native<=now+365*86400:
            return self._out("NATIVE_ESTIMATE","ESTIMATED",remaining_seconds=round(native-now),
                             finish_at=datetime.fromtimestamp(native,timezone.utc).isoformat(),
                             source="gromacs_native")
        key=(binding,run["pid"],run["birth"],run["stage_id"],progress["initial_step"],
             progress["target_step"],progress["dt_ps"])
        with self.lock:
            rows=self.samples.setdefault(key,[])
            step=progress["step"]
            if rows and (modified<rows[-1][1] or step<rows[-1][0]):
                # Invalid/regressing frame cannot be combined with another run.
                rows.clear()
            if not rows or step>rows[-1][0] and modified>rows[-1][1]:
                rows.append((step,modified))
            self.samples[key]=rows=rows[-16:]
            if len(self.samples)>256:
                for old in sorted((k for k in self.samples if k!=key),
                                  key=lambda k:self.samples[k][-1][1] if self.samples[k] else 0):
                    if len(self.samples)<=256:break
                    self.samples.pop(old,None)
            rows=list(rows)
        speed=None;source=None
        if len(rows)>=2 and rows[-1][1]-rows[0][1]>=60:
            rates=[(b[0]-a[0])/(b[1]-a[1]) for a,b in zip(rows,rows[1:])
                   if b[0]>a[0] and b[1]>a[1]]
            if rates:speed=median(rates);source="observed_progress"
        if speed is None and run.get("resumed") is False:
            started=timestamp(run.get("started_at"))
            if started is not None and modified-started>=60 and progress["step"]>progress["initial_step"]:
                speed=(progress["step"]-progress["initial_step"])/(modified-started)
                source="since_start_average"
        if not speed or speed<=0:
            return self._out("MORE_SAMPLES_REQUIRED","WARMING_UP")
        finish=modified+(progress["target_step"]-progress["step"])/speed
        if not now<finish<=now+365*86400:
            return self._out("ESTIMATE_OUTDATED")
        return self._out("CURRENT_STAGE_ONLY","ESTIMATED",source=source,
                         remaining_seconds=round(finish-now),
                         finish_at=datetime.fromtimestamp(finish,timezone.utc).isoformat(),
                         ns_per_day=round(speed*progress["dt_ps"]*86.4,3))


def job_view(binding,authenticated_owner,frame,estimates,now):
    """Return the bound owner's job observation only; no foreign fallback."""
    binding.validate()
    if authenticated_owner!=binding.owner_id:
        raise PermissionError("Job observation unavailable")
    mode,run=_match_frame(binding,frame,now)
    result={"observation":mode,"native_id":binding.native_id,"progress":None,
            "eta":StageEstimates._out("NO_VERIFIED_RUN"),"stage":None}
    if run is None:
        return result
    stage=run.get("stage")
    process_state=run.get("state")
    if run.get("readable") is True:
        progress=normalize_clock(run.get("progress"))
    else:
        progress=None
    result.update(stage=stage if type(stage) is str and stage in STAGES else "unknown",
                  process_state=process_state if type(process_state) is str and process_state in STATES else "unknown",
                  progress=progress,progress_stale=not fresh(run.get("modified_at"),now),
                  eta=estimates.calculate(binding,run,progress,now))
    return result


def resource_summary(frame,expected_cluster,now):
    """Only sanitized aggregate metrics; never expose individual processes."""
    if (type(frame) is not dict or frame.get("cluster")!=expected_cluster
            or frame.get("error") or not fresh(frame.get("observed_at"),now)):
        return {"status":"UNAVAILABLE"}
    out={"status":"OBSERVED"}
    for k in ("cpu_percent","gpu_percent"):
        out[k]=finite(frame.get(k),0,100)
    for name in ("memory","disk","gpu_memory"):
        used,total=(finite(frame.get(name+"_"+key+"_bytes")) for key in ("used","total"))
        out[name]={"used_bytes":used,"total_bytes":total} if used is not None and total and used<=total else None
    return out
