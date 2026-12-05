GATES = (
 ("G1","Point-in-time purged walk-forward and locked holdout"),
 ("G2","Expectancy, tail ES and ruin bootstrap"),
 ("G3","Chaos, gateway takeover, worker-stuck and dual-clock verification"),
 ("G4","Regulatory, broker approval, static IP and data licence"),
 ("G5","Licensed quote-driven paper execution acceptance"),
)
def evaluate_release_gates(evidence=None):
    evidence=evidence or {}
    # Evidence cannot be marked passed by booleans or caller-supplied status strings.
    return {"status":"NOT_APPROVED","live_authorized":False,
      "gates":[{"id":gid,"title":title,"status":"NOT_EVIDENCED",
        "required_artifacts":evidence.get(gid) if isinstance(evidence.get(gid),list) else []}
        for gid,title in GATES]}
