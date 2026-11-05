from pathlib import Path
import json
import sys
sys.path.insert(0, str(Path(__file__).parent))
import orchestrate_full_history_stage as orch

root = Path("validation/staging/full-history-20260815-v11").resolve()
path = root / "orchestration-state.json"
state = orch.read_json(path)
state["orchestrationPath"] = str(root / "orchestration-plan.json")
for key in ("archiveReportPath", "cacheLockPath", "prefetchReportPath"):
    if state.get(key):
        state[key] = str(root / Path(str(state[key])).name)
orch.write_json_atomic(path, state)
print(state["orchestrationPath"])
