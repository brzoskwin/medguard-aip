"""Structural tests of the whole pipeline. Spark and the Foundry libs are replaced by recording stubs,
so this proves wiring (paths, parameters, dependencies, no hardcoded dates) but NOT Spark semantics."""
import ast, glob, importlib, inspect, os, re, sys, types
from unittest.mock import MagicMock
import pytest

SRC = os.path.join(os.path.dirname(__file__), "..", "transforms-python", "src")
PKG = os.path.join(SRC, "myproject")
REGISTRY = []


class Spec:
    def __init__(self, path, checks=None): self.path, self.checks = path, checks or []
class Input(Spec): pass
class Output(Spec): pass


def _decorator(kind):
    def deco(*args, **kwargs):
        outs = [a for a in args if isinstance(a, Output)] + [v for v in kwargs.values() if isinstance(v, Output)]
        ins = {k: v for k, v in kwargs.items() if isinstance(v, Input)}
        ins.update({f"_pos{i}": a for i, a in enumerate(args) if isinstance(a, Input)})
        def wrap(fn):
            REGISTRY.append({"fn": fn, "kind": kind, "outs": outs, "ins": ins, "kwspecs": kwargs, "args": args})
            return fn
        return wrap
    return deco


@pytest.fixture(scope="module")
def modules():
    stubs = {}
    api = types.ModuleType("transforms.api")
    api.Input, api.Output = Input, Output
    api.Check = lambda *a, **k: ("check", a, k)
    api.transform_df, api.transform = _decorator("df"), _decorator("transform")
    api.incremental = lambda *a, **k: (lambda fn: fn)
    ext = types.ModuleType("transforms.external.systems")
    ext.Source = lambda rid: ("source", rid)
    ext.external_systems = lambda **k: (lambda fn: fn)
    tr = types.ModuleType("transforms"); tr.api = api; tr.expectations = MagicMock()
    for name, mod in {"transforms": tr, "transforms.api": api, "transforms.external": types.ModuleType("transforms.external"),
                      "transforms.external.systems": ext, "transforms.expectations": tr.expectations}.items():
        stubs[name] = mod
    spark = MagicMock()
    for n in ["pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.types", "pyspark.sql.window"]:
        stubs[n] = spark
    saved = {k: sys.modules.get(k) for k in stubs}
    sys.modules.update(stubs)
    sys.path.insert(0, SRC)
    REGISTRY.clear()
    for m in [k for k in sys.modules if k.startswith("myproject")]: del sys.modules[m]
    mods = {}
    for f in sorted(glob.glob(os.path.join(PKG, "datasets", "*", "*.py"))):
        if f.endswith("__init__.py"): continue
        rel = os.path.relpath(f, SRC)[:-3].replace(os.sep, ".")
        mods[rel] = importlib.import_module(rel)
    yield mods
    sys.path.remove(SRC)
    for k, v in saved.items():
        if v is None: sys.modules.pop(k, None)
        else: sys.modules[k] = v


def test_every_dataset_file_registers_exactly_one_transform(modules):
    assert len(modules) == 11
    assert len(REGISTRY) == 11

def test_each_transform_has_one_output_under_project_root_in_its_own_layer(modules):
    from myproject import config as C
    for t in REGISTRY:
        assert len(t["outs"]) == 1
        path = t["outs"][0].path
        assert path.startswith(C.PROJECT_ROOT + "/")
        layer = path[len(C.PROJECT_ROOT) + 1:].split("/")[0]
        assert layer in {"raw", "clean", "transformed", "ontology"}
        assert f"/datasets/{layer}/" in inspect.getfile(t["fn"]).replace("\\", "/")

def test_output_paths_unique(modules):
    paths = [t["outs"][0].path for t in REGISTRY]
    assert len(paths) == len(set(paths))

def test_every_input_is_produced_or_is_the_manual_watchlist(modules):
    from myproject import config as C
    produced = {t["outs"][0].path for t in REGISTRY}
    for t in REGISTRY:
        for name, spec in t["ins"].items():
            assert spec.path in produced or spec.path == C.REF_WATCHLIST, (t["fn"].__module__, name, spec.path)

def test_no_cycles_and_layers_only_flow_forward(modules):
    from myproject import config as C
    order = {"ref": 0, "raw": 1, "clean": 2, "transformed": 3, "ontology": 4}
    layer = lambda p: p[len(C.PROJECT_ROOT) + 1:].split("/")[0]
    for t in REGISTRY:
        out_l = order[layer(t["outs"][0].path)]
        for spec in t["ins"].values():
            assert order[layer(spec.path)] <= out_l, (t["fn"].__module__, spec.path)
    graph = {t["outs"][0].path: {s.path for s in t["ins"].values()} for t in REGISTRY}
    done = set(); remaining = dict(graph)
    while remaining:
        ready = [k for k, deps in remaining.items() if all(d in done or d not in graph for d in deps)]
        assert ready, "cycle detected"
        for k in ready: done.add(k); del remaining[k]

def test_compute_signatures_accept_every_declared_input(modules):
    for t in REGISTRY:
        params = set(inspect.signature(t["fn"]).parameters)
        declared = {k for k in t["ins"] if not k.startswith("_pos")}
        if t["kind"] == "transform":
            declared |= {k for k, v in t["kwspecs"].items() if isinstance(v, Output)}
        missing = declared - params
        assert not missing, (t["fn"].__module__, missing)

def test_raw_layer_is_the_only_place_that_touches_the_network(modules):
    for path in glob.glob(os.path.join(PKG, "datasets", "*", "*.py")):
        if path.endswith("__init__.py"): continue
        txt = open(path).read()
        is_raw = os.sep + "raw" + os.sep in path
        assert ("external_systems" in txt) == is_raw, path

def test_no_hardcoded_dates_paths_or_rids_outside_config(modules):
    date_like = re.compile(r"(?<![\w.-])(19|20)\d{2}(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])(?![\w.-])|(?<![\w.])(19|20)\d{2}-\d{2}-\d{2}")
    for path in glob.glob(os.path.join(PKG, "**", "*.py"), recursive=True):
        if path.endswith("config.py"): continue
        txt = open(path).read()
        assert not date_like.search(txt), f"hardcoded date in {path}"
        assert "/YOUR_SPACE" not in txt and "ri.magritte" not in txt, f"path or RID outside config in {path}"
        assert "datetime.utcnow" not in txt, f"deprecated utcnow in {path}"

def test_config_placeholders_are_the_only_things_to_edit():
    txt = open(os.path.join(PKG, "config.py")).read()
    assert txt.count("/YOUR_SPACE") == 1 and txt.count("REPLACE_") == 3

def test_incremental_raw_never_sets_write_mode_and_passes_previous_schema():
    txt = open(os.path.join(PKG, "datasets", "raw", "openfda_recalls_raw.py")).read()
    assert "set_mode" not in txt and 'dataframe("previous", schema=SCHEMA)' in txt and "@incremental" in txt

def test_every_output_in_clean_and_above_has_a_primary_key_check(modules):
    for t in REGISTRY:
        if "/raw/" in t["outs"][0].path: continue
        assert t["outs"][0].checks, t["fn"].__module__
