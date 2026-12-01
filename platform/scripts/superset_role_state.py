"""The verdict of the `role` row in verify-superset-nova-identity.sh (stardelt#2604).

Pure: the caller passes the three numbers the Superset pod printed. A fresh install has no
dataset for the role to be granted, which is UNVERIFIED (exit 3), not a failed gate;
`tables` is `-1` when the count could not be read, and then the old rule applies.
"""


def state(permissions: str, datasets: str, tables: str) -> tuple[str, str]:
    """`(state, note)` for the role row: missing, unverified, fail or ok."""
    if not permissions or not datasets or not tables:
        return "missing", "the role's permissions and dataset grants were not printed"
    if int(tables) == 0:
        return "unverified", "the instance has no dataset yet (run make demo-shop, or import a dashboard)"
    if int(datasets) == 0:
        return "fail", "the role holds no datasource_access on the dataset(s) that exist"
    return "ok", f"{permissions} permissions, {datasets} dataset(s)"


if __name__ == "__main__":
    import sys

    verdict, note = state(*sys.argv[1:4])
    print(verdict, note)
