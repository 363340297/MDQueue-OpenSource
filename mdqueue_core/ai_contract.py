"""MDQueue tools v1. No filenames, expressions, executable or principal parameters."""
import re
import uuid

UUID4 = {"type":"string","pattern":"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"}
TASK = dict(input_id=UUID4,label={"type":"string","minLength":1,"maxLength":48},
            priority={"type":"string","enum":["normal","exploration"]})
REQUEST = dict(request_id=UUID4)
TOOLS = {
    "list_inputs": ("List verified input IDs and dimensions owned by this member.",{}),
    "inspect_input": ("Inspect one verified input. Never infer parameters.",dict(input_id=UUID4)),
    "list_tasks": ("List the member's task states and last observations.",{}),
    "get_task": ("Inspect one logical request. Null observations are unknown.",REQUEST),
    "get_queue_status": ("Summarize only this member's visible tasks and admission window.",{}),
    "preflight_task": ("Check current admission and limits. No reservation or dispatch.",TASK),
    "submit_task": ("Register once after explicit approval. Persist a UUID4 before calling. "
                    "On uncertainty reconcile that ID only. Registration is not execution.",dict(**TASK,**REQUEST)),
    "reconcile_request": ("Read stored receipts for the original request without retry.",REQUEST),
    "list_results": ("List verified result references only. No scientific content.",{}),
    "get_result": ("Recheck the completed frame and return its digest and download reference.",REQUEST),
}


def validate(name, args):
    if type(name) is not str or name not in TOOLS or type(args) is not dict:
        raise ValueError()
    fields = TOOLS[name][1]
    if set(args)!=set(fields):
        raise ValueError()
    for key,value in args.items():
        if type(value) is not str or len(value)>48:
            raise ValueError()
        if key.endswith("_id"):
            if not re.fullmatch(UUID4["pattern"],value) or str(uuid.UUID(value))!=value:
                raise ValueError()
        elif key=="priority":
            if value not in ("exploration","normal"):
                raise ValueError()
        elif key=="label":
            if not re.fullmatch(r"[\w][\w .-]{0,47}",value) or value!=value.strip() or ".." in value:
                raise ValueError()


def tools(names):
    return [dict(name=name,description=text,inputSchema=dict(type="object",properties=fields,
                 required=list(fields),additionalProperties=False))
            for name,(text,fields) in TOOLS.items() if name in names]
