#!/usr/bin/env python3
"""
cpmip_collect.py - measure the CMIP7 CPMIP metrics that come from Slurm accounting and disk usage.

The CMIP7 spreadsheet asks for values a modelling centre knows (institute, platform, model, ...),
which you type in directly, and for values that must be measured or added up over the model
components. This script gives the second kind for each setup (platform + experiment type + model),
by tier, and also CHSY, core-hours per simulated year. Definitions: Guidelines, version 1.5.

    python3 cpmip_collect.py init     answer a few questions, creates (or adds to) cpmip.ini
    python3 cpmip_collect.py check    shows what can be measured, writes nothing
    python3 cpmip_collect.py run      also saves them in cpmip_results/

Add --ssh HOST to run it from your laptop against a cluster, for example:

    python3 cpmip_collect.py check --ssh mn5

Needs Python 3.6 or newer and nothing else. It only reads: it never submits jobs and
never changes your files. It uses the network only for --ssh, and only to that host.

Guidelines (metric definitions): https://zenodo.org/records/21258398
CMIP7 Energy Consumption and Carbon Footprint Task Team: https://wcrp-cmip.org/cmip7-task-teams/energy-consumption/
Issues or doubts: energy-carbon-questionnaire@wcrp-cmip.org
CMIP6 CPMIP paper:  https://gmd.copernicus.org/articles/17/3081/2024/gmd-17-3081-2024.html

Maintainers: the reported metrics are defined only in METRICS. Each metric formula is in
evaluate_simulation() or build_row().
"""

import argparse
import collections
import configparser
import csv
import datetime
import difflib
import fnmatch
import glob
import io
import json
import os
import re
import shlex
import shutil
import statistics
import subprocess
import sys
import tempfile

TOOL_VERSION = "0.1.0"
GUIDE_VERSION = "1.5"
CONTACT = "energy-carbon-questionnaire@wcrp-cmip.org"
GUIDELINES = "https://zenodo.org/records/21258398"
TASK_TEAM = "CMIP7 Energy Consumption and Carbon Footprint Task Team"

# --- Spreadsheet layout. A change in the spreadsheet is one edit here. ---

DECIMALS = ".2f"                 # every metric, except where a value would round to 0.00
SMALL_DECIMALS = ".5f"           # Data Output Intensity is typically 0.0001 to 0.05

# The measured metrics, as the Guide groups them. (key, label, tier, number format)
METRICS = [
    ("core_hours", "Total Core-Hours", 1, DECIMALS),
    ("data_output_gb", "Total Data Output [GB]", 1, DECIMALS),
    ("energy_mj", "Dynamic Energy Consumption [MJ]", 1, DECIMALS),
    ("energy_total_mj", "Total Energy Consumption [MJ]", 1, DECIMALS),
    ("sypd", "SYPD", 2, DECIMALS),
    ("qsypd", "QSYPD", 2, DECIMALS),
    ("rsypd", "RSYPD", 2, DECIMALS),
    ("parallelisation", "Parallelisation", 2, None),
    ("data_output_intensity", "Data Output Intensity [GB/core-hour]", 2, SMALL_DECIMALS),
    ("grid_points", "Number of Grid Points", 2, "d"),
    ("complexity", "Complexity", 3, "d"),
    ("data_output_cost", "Data Output Cost", 3, DECIMALS),
    ("coupling_cost", "Coupling Cost", 3, DECIMALS),
    ("memory_bloat", "Memory Bloat", 3, DECIMALS),
]
CHSY = ("chsy", "CHSY [core-hours per simulated year]", 0, DECIMALS)      # not asked by the Guide

EXPERIMENT_TYPES = {"production": "Production", "tuning": "Tuning", "discarded": "Discarded"}

# --- Accounting constants ---

SACCT_FIELDS = ["JobID", "JobName", "State", "Submit", "Eligible", "Start", "End",
                "ElapsedRaw", "AllocCPUS", "NNodes", "NTasks", "AllocTRES",
                "ConsumedEnergyRaw", "AveRSS"]
SACCT_BATCH = 400                # job IDs per sacct call
FAILED_STATES = {"FAILED", "TIMEOUT", "NODE_FAIL", "OUT_OF_MEMORY", "CANCELLED", "BOOT_FAIL",
                 "DEADLINE", "PREEMPTED"}
NO_VAL_ENERGY = 2 ** 63          # Slurm writes huge NO_VAL numbers when there is no reading
SHORT_JOB_S = 120                # a shorter job with no energy reading counts as zero energy
MPIRUN_DAEMONS = {"orted", "prted"}  # Open MPI's mpirun starts these on every node but its own
MAX_JOB_POWER_RATIO = 1.5        # whole-job power per node above this x that of the model steps is a wrong reading
MIN_NODE_POWER_W = 50            # a step reading below this per node is broken: no compute node draws so little
DEFAULT_GATHER_S = 30            # Slurm's default accounting sampling period
MAX_ESTIMATED_COMPLEXITY = 1000  # a restart-based estimate above this is not a count of gridded fields
SIZE_TIMEOUT_S = 7200            # walking a large output tree over ssh can take a while
REMOTE_SIZE_COMMAND = "_remote_size"
ENERGY_METHODS = {
    "rapl": "hardware counters (RAPL, CPU and DRAM only) via Slurm",
    "ipmi": "IPMI/BMC via Slurm",
    "pm_counters": "HPE/Cray power counters via Slurm",
    "xcc": "Lenovo XCC via Slurm",
    "gpu": "GPU counters via Slurm",
}

SIZE_UNITS = {"b": 1.0, "kb": 1e3, "mb": 1e6, "gb": 1e9, "tb": 1e12, "pb": 1e15,
              "kib": 2.0 ** 10, "mib": 2.0 ** 20, "gib": 2.0 ** 30, "tib": 2.0 ** 40}
ENERGY_UNITS = {"j": 1.0, "kj": 1e3, "mj": 1e6, "gj": 1e9, "kwh": 3.6e6, "mwh": 3.6e9}
SACCT_MEMORY_UNITS = {"": 1, "K": 2 ** 10, "M": 2 ** 20, "G": 2 ** 30, "T": 2 ** 40}  # Slurm: base 1024


class CollectorError(Exception):
    """A problem the user can fix; printed without a traceback."""


# --- Configuration file ---

SECTION_KEYS = {
    "machine": {"cores_per_node", "idle_power_w", "accounting_csv"},
    "simulation": {"machine", "model", "type", "components",
                   # one chunk (one job of the simulation), as an example of all of them
                   "chunk_job", "rundir", "years_per_chunk", "all_output", "executables",
                   # all jobs of the simulation
                   "jobs", "jobs_file", "job_name", "since", "until", "users",
                   "failed_jobs", "chsy_no_io", "chsy_standalone", "coupling_cost",
                   "energy", "energy_total", "energy_source"},
}
# Per component, as <component>.<key> in the simulation section. Components are the numerical models only.
COMPONENT_KEYS = {"grid", "levels", "prognostic_variables", "data_output", "restart", "executable"}
JOB_ID = r"^\d+(_\d+)?(\+\d+)?$"


def split_list(text):
    """Split a comma or newline separated value."""
    return [item.strip() for item in re.split(r"[,\n]", text or "") if item.strip()]


def split_words(text):
    """Paths, globs or job IDs separated by commas or spaces."""
    return (text or "").replace(",", " ").split()


def parse_quantity(text, units):
    """'7500 GB' -> 7.5e12 in the base unit; None if the text is not a number with a unit."""
    match = re.match(r"^\s*([0-9]*\.?[0-9]+(?:[eE][+-]?[0-9]+)?)\s*([A-Za-z]+)\s*$", text or "")
    if not match or match.group(2).lower() not in units:
        return None
    return float(match.group(1)) * units[match.group(2).lower()]


def to_number(text):
    """A number, or a fraction such as 1/12; ValueError if neither."""
    top, slash, bottom = str(text).partition("/")
    try:
        return float(top) / float(bottom) if slash else float(text)
    except ZeroDivisionError:
        raise ValueError(f"division by zero in {text}")


def parse_ratio(text):
    """'0.26' or '26%' -> 0.26; None if neither. A plain number above 1 is refused, as it is probably a percentage."""
    match = re.match(r"^\s*(-?[0-9]*\.?[0-9]+)\s*(%?)\s*$", text or "")
    if not match:
        return None
    value = float(match.group(1)) / (100.0 if match.group(2) else 1.0)
    return value if match.group(2) or value <= 1 else None


RATIO_HINT = "write a ratio such as 0.26, or a percentage such as 26%"


def parse_job_ids(text, where, errors):
    """Job IDs from a value; keeps array tasks (123_4), drops heterogeneous suffixes (123+0)."""
    tokens = split_words(text)
    errors.extend(f"{where}: '{t}' is not a job ID" for t in tokens if not re.match(JOB_ID, t))
    return [t.split("+")[0] for t in tokens if re.match(JOB_ID, t)]


def number(section, key, errors, kind=float):
    """Optional numeric value of a section; None if it is absent."""
    raw = section.get(key)
    if raw in (None, ""):
        return None
    try:
        return kind(to_number(raw))
    except ValueError:
        errors.append(f"[{section.name}] {key} = {raw}: a number is expected")
        return None


def load_config(path):
    """Read and validate the configuration; reports every mistake at once."""
    if not os.path.exists(path):
        raise CollectorError(f"{path} not found. Create it with:  python3 {sys.argv[0]} init")
    parser = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=(";", "#"))
    try:
        parser.read(path, encoding="utf-8")
    except configparser.Error as err:
        raise CollectorError(f"cannot read {path}: {err}")
    errors, cfg = [], {"machines": {}, "simulations": []}
    for title in parser.sections():
        section, kind = parser[title], title.split()[0]
        if kind not in SECTION_KEYS:
            errors.append(f"[{title}]: unknown section; use machine or simulation")
            continue
        errors += [unknown_setting(title, key, SECTION_KEYS[kind]) for key in section
                   if key not in SECTION_KEYS[kind] and not (kind == "simulation" and "." in key)]   # checked per component
        name = section_title(section, errors) if kind != "simulation" else ""
        if kind == "machine" and name:
            load_machine(section, name, cfg, errors)
    for title in parser.sections():
        if title.split()[0] == "simulation":
            load_simulation(parser[title], cfg, errors)
    if not cfg["simulations"] and not errors:
        errors.append("no [simulation ...] section found")
    if errors:
        raise CollectorError(f"Please fix {path}:\n  - " + "\n  - ".join(errors))
    return cfg


def section_title(section, errors):
    """The NAME of a [kind NAME] section; empty, with an error, if it has none."""
    title = section.name.partition(" ")[2].strip()
    if not title:
        errors.append(f"[{section.name}]: write [{section.name} NAME]")
    return title


def unknown_setting(title, key, allowed):
    close = difflib.get_close_matches(key, allowed, 1)
    return f"[{title}]: unknown setting '{key}'" + (f" (did you mean {close[0]}?)" if close else "")


def load_machine(section, name, cfg, errors):
    values = {"name": name, "accounting_csv": section.get("accounting_csv", ""),
              "cores_per_node": number(section, "cores_per_node", errors, int),
              "idle_power_w": number(section, "idle_power_w", errors)}
    if not values["cores_per_node"] and not values["accounting_csv"]:
        errors.append(f"[{section.name}]: set cores_per_node, the physical cores of one node (without hyperthreads)")
    cfg["machines"][name] = values


GRID_HINT = "write the number of horizontal points, or lon x lat such as 362x292"


def horizontal_points(grid):
    """Horizontal points of a grid: a number of points, or lon x lat such as 362x292; None if neither."""
    match = re.match(r"^\s*(\d+)\s*(?:[xX*]\s*(\d+)\s*)?$", grid)
    return int(match.group(1)) * int(match.group(2) or 1) if match else None


def in_rundir(spec, rundir):
    """Paths relative to the run directory of the chunk; sizes ('2 GB') and absolute paths stay as they are."""
    if not spec or not rundir or parse_quantity(spec, SIZE_UNITS) is not None:
        return spec
    return ", ".join(item if item.startswith(("/", "~", "$")) else f"{rundir.rstrip('/')}/{item}" for item in split_words(spec))


EXECUTABLE = re.compile(r"[\s,]*(.+?):(\d+)(?=[\s,]|$)")


def parse_executables(text):
    """[(path or size, processes)] from 'a.exe:595, b.exe:187' or 'a.exe:595 b.exe:187'; None if malformed."""
    rest = EXECUTABLE.sub("", text or "").strip(" ,\t")
    return None if rest else [(path.strip(), int(count)) for path, count in EXECUTABLE.findall(text or "")]


def load_simulation(section, cfg, errors):
    name = section_title(section, errors)
    where = f"[{section.name}]"
    if not name:
        return
    raw = dict(section)
    if raw.get("machine") not in cfg["machines"]:
        errors.append(f"{where}: machine '{raw.get('machine', '')}' has no [machine ...] section")
    if not raw.get("model"):
        errors.append(f"{where}: set model = NAME, the name of the model")
    label = EXPERIMENT_TYPES.get(raw.get("type", "").strip().lower())
    if not label:
        errors.append(f"{where}: type must be production, tuning or discarded")
    selectors = [k for k in ("jobs", "jobs_file", "job_name") if raw.get(k)]
    if len(selectors) > 1:
        errors.append(f"{where}: use only one of {', '.join(selectors)}")
    if not selectors:
        errors.append(f"{where}: say which jobs belong to it with jobs, jobs_file or job_name")
    if raw.get("job_name") and not raw.get("since"):
        errors.append(f"{where}: job_name also needs since = YYYY-MM-DD (first day to search)")
    if not raw.get("years_per_chunk") and label != "Discarded":
        errors.append(f"{where}: set years_per_chunk, the simulated years of one chunk (one job)")
    chunk = parse_job_ids(raw.get("chunk_job"), where, errors)
    if len(chunk) != 1:
        errors.append(f"{where}: set chunk_job, the ID of one job of the simulation that completed normally")
    if raw.get("executables") and needs_executables(raw["executables"]):
        errors.append(f"{where} executables: {needs_executables(raw['executables'])}")
    numbers = {k: number(section, k, errors) for k in ("years_per_chunk", "chsy_no_io", "chsy_standalone")}
    energy = {}
    for key in ("energy", "energy_total"):
        energy[key] = parse_quantity(raw.get(key, ""), ENERGY_UNITS)
        if raw.get(key) and energy[key] is None:
            errors.append(f"{where}: {key} = {raw[key]}: write a number with a unit, such as 6615 MJ")
    coupling = parse_ratio(raw.get("coupling_cost"))
    if raw.get("coupling_cost") and coupling is None:
        errors.append(f"{where}: coupling_cost = {raw['coupling_cost']}: {RATIO_HINT}")
    if raw.get("coupling_cost") and raw.get("chsy_standalone"):
        errors.append(f"{where}: use only one of coupling_cost and chsy_standalone")
    failed_ids = parse_job_ids(raw.get("failed_jobs"), where, errors)
    if len(chunk) == 1 and chunk[0] in failed_ids:
        errors.append(f"{where}: chunk_job {chunk[0]} is in failed_jobs: choose a job whose model completed")
    rundir = raw.get("rundir", "")
    components = [c.lower() for c in split_list(raw.get("components"))]
    if not components:
        errors.append(f"{where}: set components, the numerical model components such as oifs, nemo (not I/O servers)")
    for key in (k for k in raw if "." in k):
        comp, _, field = key.partition(".")
        if comp not in components:
            errors.append(f"{where}: {key}: '{comp}' is not in components")
        elif field not in COMPONENT_KEYS:
            errors.append(unknown_setting(section.name, key, [f"{comp}.{k}" for k in COMPONENT_KEYS]))
    sim = dict(raw, **numbers, **energy, name=name, label=label, chunk_job=chunk[0] if len(chunk) == 1 else "",
               coupling_cost=coupling, failed_job_ids=set(failed_ids),
               executables=[(in_rundir(path, rundir), count) for path, count in parse_executables(raw.get("executables")) or []],
               all_output=in_rundir(raw.get("all_output", ""), rundir), components={})
    for comp in components:
        values = {k: number(section, f"{comp}.{k}", errors, int) for k in ("levels", "prognostic_variables")}
        values.update({k: in_rundir(raw.get(f"{comp}.{k}", ""), rundir) for k in ("data_output", "restart")})
        values["grid"] = raw.get(f"{comp}.grid", "")
        values["horizontal_points"] = horizontal_points(values["grid"]) if values["grid"] else None
        if values["grid"] and values["horizontal_points"] is None:
            errors.append(f"{where} {comp}.grid = {values['grid']}: {GRID_HINT}")
        executable = raw.get(f"{comp}.executable", "")
        if executable and needs_executables(executable, one=True):
            errors.append(f"{where} {comp}.executable: {needs_executables(executable, one=True)}")
        executable = (parse_executables(executable) or [None])[0]
        values["executable"] = (in_rundir(executable[0], rundir), executable[1]) if executable else None
        sim["components"][comp] = values
    sim["job_ids"] = parse_job_ids(sim.get("jobs"), where, errors)
    if sim.get("jobs_file"):
        try:
            with open(sim["jobs_file"], encoding="utf-8") as handle:
                text = "\n".join(line for line in handle if not line.lstrip().startswith("#"))
            sim["job_ids"] = parse_job_ids(text, where, errors)
        except OSError as err:
            errors.append(f"{where}: cannot read jobs_file: {err}")
    cfg["simulations"].append(sim)


# --- Accounting ---

REMOTE = {"host": None, "folder": None}     # set by --ssh


def ssh_command():
    """ssh with one shared connection, so a password or second factor is asked only once."""
    return ["ssh", "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=30", "-o", "ControlMaster=auto",
            "-o", "ControlPath=" + os.path.join(REMOTE["folder"], "c"), "-o", "ControlPersist=120"]


def run_command(command, input_text="", timeout=600):
    """(return code, stdout, stderr), on the --ssh host if there is one.
    Return code 127 if the command does not exist."""
    if REMOTE["host"]:
        # A login shell, because sacct or $SCRATCH may only be set up there.
        inner = " ".join(shlex.quote(part) for part in command)
        command = ssh_command() + [REMOTE["host"], "bash -lc " + shlex.quote(inner)]
    try:
        done = subprocess.run(command, input=input_text, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              encoding="utf-8", errors="replace", timeout=timeout)
    except FileNotFoundError:
        return 127, "", f"{command[0]}: command not found"
    except subprocess.TimeoutExpired:
        return 124, "", f"{command[0]}: timed out"
    if REMOTE["host"] and done.returncode == 255:       # ssh itself failed, not the remote command
        raise CollectorError(f"ssh to {REMOTE['host']} failed: {last_line(done.stderr)}")
    return done.returncode, done.stdout, done.stderr


def last_line(text):
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    return lines[-1] if lines else "no error message"


def open_remote(host):
    """Connect for --ssh; any password prompt comes from ssh on the terminal."""
    REMOTE["folder"] = tempfile.mkdtemp(prefix="cpmip-")
    REMOTE["host"] = host
    print(f"Connecting to {host} ...", flush=True)
    code, _, err = run_command(["true"])
    if code != 0:
        raise CollectorError(f"cannot connect to {host}: {last_line(err)}")


def close_remote():
    if REMOTE["folder"]:
        try:
            subprocess.run(ssh_command() + ["-O", "exit", REMOTE["host"]], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=30)
        except (OSError, subprocess.TimeoutExpired):
            pass
        shutil.rmtree(REMOTE["folder"], ignore_errors=True)
        REMOTE["host"] = REMOTE["folder"] = None


def next_command(name):
    """The command line to suggest next, keeping --ssh."""
    return f"python3 {sys.argv[0]} {name}" + (f" --ssh {REMOTE['host']}" if REMOTE["host"] else "")


def parse_time(text):
    """Epoch seconds of a Slurm timestamp; None for Unknown / None / empty."""
    try:
        return datetime.datetime.strptime((text or "").strip(), "%Y-%m-%dT%H:%M:%S").timestamp()
    except ValueError:
        return None


def to_int(text):
    try:
        return int(float(text))
    except (TypeError, ValueError):
        return 0


def parse_energy(text):
    """Joules; None when there is no valid reading (blank, 0 or Slurm's NO_VAL)."""
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    return value if 0 < value < NO_VAL_ENERGY else None


def parse_memory(text):
    """Bytes from a sacct memory field. A bare number is bytes; K/M/G/T are base 1024."""
    match = re.match(r"^([0-9.]+)([KMGT]?)$", (text or "").strip())
    return float(match.group(1)) * SACCT_MEMORY_UNITS[match.group(2)] if match else None


def parse_gpus(tres):
    """GPUs in an AllocTRES string; typed entries are only used when no total is given."""
    total = re.search(r"gres/gpu=(\d+)", tres or "")
    if total:
        return int(total.group(1))
    return sum(int(n) for n in re.findall(r"gres/gpu:[^=,]+=(\d+)", tres or ""))


def job_state_kind(states, elapsed):
    """completed, failed, skipped (never ran) or active, from the state of each het component."""
    if states and all(s == "COMPLETED" for s in states):
        return "completed"
    if any(s in FAILED_STATES for s in states):
        return "failed" if elapsed > 0 else "skipped"
    return "active"


def component_energy(alloc, steps):
    """(joules, node-seconds they cover, source) of one job component, or (None, 0, ""). Source "job": the whole
    job, i.e. every node of the allocation for the whole job, whatever ran in it, like the core-hours. Source
    "steps": the job has no reading. Source "implausible": the job's power per node is more than
    MAX_JOB_POWER_RATIO times that of the model steps, a wrong reading Slurm sometimes records. With "steps" and
    "implausible" the steps that ran the model (srun or mpirun) are used. Open MPI's mpirun starts its daemons
    (orted) on every node but its own, whose ranks run in the batch step: then that step is added. The steps
    are only compared with the job when each draws at least MIN_NODE_POWER_W per node: a step can be broken
    too (e.g. an orted step of a job cancelled before the model started)."""
    reading = lambda row: parse_energy(row.get("ConsumedEnergyRaw"))
    node_seconds = lambda row: to_int(row.get("NNodes")) * to_int(row.get("ElapsedRaw"))
    measured = [s for s in steps if s["step"].isdigit() and reading(s) is not None]
    daemons = [s for s in measured if s.get("JobName") in MPIRUN_DAEMONS]
    if daemons:
        measured = daemons + [s for s in steps if s["step"] == "batch" and reading(s) is not None]
    model = (sum(reading(s) for s in measured), sum(node_seconds(s) for s in measured)) if measured else None
    job = (reading(alloc), node_seconds(alloc)) if reading(alloc) is not None else None
    if job is None:
        return model + ("steps",) if model else (None, 0, "")
    broken = any(node_seconds(s) and reading(s) / node_seconds(s) < MIN_NODE_POWER_W for s in measured)
    if model and not broken and job[1] and model[1] and job[0] / job[1] > MAX_JOB_POWER_RATIO * model[0] / model[1]:
        return model + ("implausible",)
    return job + ("job",)


def component_memory(steps, nodes, min_step_s):
    """(bytes, reason): memory in use, AveRSS x NTasks of the model step (the longest of the numbered steps with
    most tasks) plus that of the batch step. With mpirun the batch step holds the ranks of the first node; with
    srun it holds only the job script."""
    measured = lambda step: (to_int(step.get("NTasks")), to_int(step.get("ElapsedRaw")), parse_memory(step.get("AveRSS")))
    usable = lambda kind: [m for m in (measured(s) for s in steps if kind(s["step"])) if m[0] and m[2]]
    model, batch = usable(str.isdigit), usable(lambda name: name == "batch")
    if not model and not batch:
        return None, "Slurm recorded no memory use (AveRSS) for this job"
    tasks, elapsed, average = max(model) if model else (0, batch[0][1], 0)
    if elapsed < min_step_s:
        return None, f"the model step ran {elapsed} s, shorter than Slurm's memory sampling"
    if tasks + sum(b[0] for b in batch) < nodes:
        return None, ("the model was not started through Slurm (srun, or mpirun with Slurm support), so Slurm "
                      "only saw part of its memory")
    return tasks * average + sum(b[0] * b[2] for b in batch), ""


def rows_to_jobs(rows, min_step_s, cores_per_node):
    """Turn sacct rows (allocations and steps) into one record per job."""
    grouped = {}
    for row in rows:
        main, _, step = row["JobID"].partition(".")
        base, _, component = main.partition("+")
        job = grouped.setdefault(base, {"allocs": {}, "steps": {}})
        if step:
            job["steps"].setdefault(component, []).append(dict(row, step=step))
        else:
            job["allocs"][component] = row
    return [build_job(base, group["allocs"], group["steps"], min_step_s, cores_per_node)
            for base, group in grouped.items() if group["allocs"]]


def build_job(base, allocs, steps, min_step_s, per_node):
    """One job, from the allocation row of each of its components (one unless heterogeneous)."""
    parts = list(allocs.values())
    field = lambda name: [to_int(a.get(name)) for a in parts]
    times = lambda name: known(parse_time(a.get(name)) for a in parts)
    cpus, nodes, seconds = field("AllocCPUS"), field("NNodes"), field("ElapsedRaw")
    # AllocCPUS can count hyperthreads, so each component is capped at its physical cores.
    cores = [min(c, n * per_node) for c, n in zip(cpus, nodes)]
    states = [(a.get("State") or "UNKNOWN").split()[0].rstrip("+") for a in parts]
    energies = [component_energy(a, steps.get(c, [])) for c, a in allocs.items()]
    memories = [component_memory(steps.get(c, []), to_int(a.get("NNodes")), min_step_s) for c, a in allocs.items()]
    return {
        "id": base, "name": parts[0].get("JobName", ""), "state": "+".join(sorted(set(states))),
        "kind": job_state_kind(states, max(seconds)), "submit": min(times("Submit"), default=None),
        "eligible": min(times("Eligible"), default=None), "start": min(times("Start"), default=None),
        "end": max(times("End"), default=None), "elapsed": max(seconds), "nodes": sum(nodes), "cpus": sum(cpus),
        "cores": sum(cores), "core_hours": sum(c * e for c, e in zip(cores, seconds)) / 3600.0,
        "partial_node": sum(cpus) < sum(nodes) * per_node,
        "gpus": sum(parse_gpus(a.get("AllocTRES")) for a in parts), "energy_j": total_or_none([e for e, _, _ in energies]),
        "energy_node_s": sum(n for _, n, _ in energies),
        "energy_from": next((s for s in ("implausible", "steps", "job") if s in {f for _, _, f in energies}), ""),
        "memory_bytes": total_or_none([m for m, _ in memories]), "memory_reason": next((r for _, r in memories if r), ""),
    }


def known(values):
    return [v for v in values if v is not None]


def total_or_none(values):
    """The sum, or None if a value is missing: a partial total would mislead."""
    return None if None in values else sum(values)


class SlurmAccounting:
    """Accounting from sacct and scontrol."""

    def __init__(self, machine):
        self.machine = machine
        code, out, _ = run_command(["scontrol", "show", "config"])
        pairs = [line.split("=", 1) for line in out.splitlines() if "=" in line] if code == 0 else []
        self.settings = {key.strip(): value.strip() for key, value in pairs}
        self.energy_plugin = self.settings.get("AcctGatherEnergyType", "").split("/")[-1]
        self.energy_method = ENERGY_METHODS.get(self.energy_plugin,
                                                f"Slurm accounting ({self.energy_plugin or 'plugin unknown'})")
        self.uses_pss = "usepss" in self.settings.get("JobAcctGatherParams", "").lower()

    @property
    def min_step_s(self):
        text = self.settings.get("JobAcctGatherFrequency", "")
        match = re.search(r"task=(\d+)", text) or re.match(r"\s*(\d+)", text)
        return (int(match.group(1)) if match else DEFAULT_GATHER_S) + 5

    def sacct(self, selection):
        """Rows of sacct for a selection (list of command arguments)."""
        fields = list(SACCT_FIELDS)
        while True:
            code, out, err = run_command(["sacct", "--parsable2", "--noheader", "--noconvert",
                                          "--format=" + ",".join(fields)] + selection)
            invalid = re.search(r"Invalid field requested: \"?(\w+)", err, re.I)
            if not (code != 0 and invalid and invalid.group(1) in fields and len(fields) > 1):
                break
            fields = [f for f in fields if f.lower() != invalid.group(1).lower()]
        if code == 127:
            where = REMOTE["host"] or "this machine"
            raise CollectorError(f"sacct was not found on {where}. Run the script on a login node of the cluster, "
                                 f"use --ssh, or export the accounting and set accounting_csv in [machine ...].")
        if code != 0:
            raise CollectorError(f"sacct failed: {err.strip()}")
        lines = (line.split("|") for line in out.splitlines())
        return [dict(zip(fields, parts)) for parts in lines if len(parts) == len(fields)]

    def fetch(self, sim):
        """(jobs, notes) for the jobs of a simulation."""
        to_jobs = lambda rows: rows_to_jobs(rows, self.min_step_s, self.machine["cores_per_node"])
        ids = sim.get("job_ids")
        if not ids:
            options = (("--starttime", "since"), ("--endtime", "until"), ("--user", "users"))
            selection = [part for flag, key in options if sim.get(key) for part in (flag, sim[key])]
            return [j for j in to_jobs(self.sacct(selection)) if fnmatch.fnmatchcase(j["name"], sim["job_name"])], []
        jobs = to_jobs([row for i in range(0, len(ids), SACCT_BATCH)
                        for row in self.sacct(["--jobs", ",".join(ids[i:i + SACCT_BATCH])])])
        missing = sorted(set(ids) - ({j["id"] for j in jobs} | {j["id"].split("_")[0] for j in jobs}))
        notes = [f"{len(missing)} job IDs are not in the accounting database, possibly purged by the "
                 f"site: {', '.join(missing[:5])}{' ...' if len(missing) > 5 else ''}"] if missing else []
        return jobs, notes


class CsvAccounting:
    """Accounting from a CSV file, for other schedulers or when sacct cannot be used.

    Columns: job_id, state, submit, start, end, nodes, cores. Optional: job_name, eligible,
    gpus, energy_j, memory_bytes. Times as YYYY-MM-DDTHH:MM:SS; cores are physical cores.
    """

    energy_plugin = "csv"
    energy_method = "accounting file provided by the centre"
    uses_pss = False

    def __init__(self, machine):
        self.path = machine["accounting_csv"]
        try:
            with open(self.path, newline="", encoding="utf-8") as handle:
                self.rows = list(csv.DictReader(handle))
        except OSError as err:
            raise CollectorError(f"cannot read accounting_csv: {err}")
        absent = {"job_id", "state", "submit", "start", "end", "nodes", "cores"} - set(self.rows[0] if self.rows else [])
        if absent:
            raise CollectorError(f"{self.path}: missing columns {', '.join(sorted(absent))}")

    def fetch(self, sim):
        wanted = set(sim.get("job_ids", []))

        def selected(row):
            if wanted:
                return row["job_id"] in wanted
            return (fnmatch.fnmatchcase(row.get("job_name", ""), sim.get("job_name", ""))
                    and sim.get("since", "") <= row["start"][:10] <= sim.get("until", "9999"))
        absent = wanted - {row["job_id"] for row in self.rows}
        jobs = [self.to_job(r) for r in self.rows if selected(r)]
        return jobs, [f"{len(absent)} job IDs are not in {self.path}"] if absent else []

    @staticmethod
    def to_job(row):
        start, end = parse_time(row["start"]), parse_time(row["end"])
        elapsed = int(end - start) if start is not None and end is not None else 0
        state, cores, memory = row["state"].strip().upper(), to_int(row["cores"]), parse_memory(row.get("memory_bytes"))
        return {"id": row["job_id"], "name": row.get("job_name", ""), "state": state,
                "kind": job_state_kind([state], elapsed), "submit": parse_time(row["submit"]),
                "eligible": parse_time(row.get("eligible")), "start": start, "end": end, "elapsed": elapsed,
                "nodes": to_int(row["nodes"]), "cpus": cores, "cores": cores, "core_hours": cores * elapsed / 3600.0,
                "partial_node": False, "gpus": to_int(row.get("gpus")), "energy_j": parse_energy(row.get("energy_j")),
                "energy_node_s": to_int(row["nodes"]) * elapsed, "energy_from": "job",
                "memory_bytes": memory, "memory_reason": "" if memory else "no memory_bytes in the accounting file"}


def accounting_for(machine, cache):
    if machine["name"] not in cache:
        cache[machine["name"]] = CsvAccounting(machine) if machine.get("accounting_csv") else SlurmAccounting(machine)
    return cache[machine["name"]]


# --- File sizes ---

def tree_size(paths, problems):
    """Apparent size in bytes of files and folders. Links inside folders are not followed;
    hard-linked files and repeated paths count once."""
    total, seen, stack = 0, set(), []

    def visit(path, status, is_dir, given=False):
        nonlocal total
        inode = (status.st_dev, status.st_ino)
        if is_dir or given or status.st_nlink > 1:      # remembering every plain file would use too much memory
            if inode in seen:
                return
            seen.add(inode)
        if is_dir:
            stack.append(path)
        else:
            total += status.st_size

    for path in map(os.path.realpath, paths):
        visit(path, os.stat(path), os.path.isdir(path), given=True)
    while stack:
        try:
            for entry in os.scandir(stack.pop()):
                if not entry.is_symlink():
                    visit(entry.path, entry.stat(follow_symlinks=False), entry.is_dir(follow_symlinks=False))
        except OSError as err:
            problems.append(str(err))
    return total


def measure_paths(spec):
    """(bytes, why-missing) of paths and globs on this machine."""
    matches = {item: glob.glob(os.path.expanduser(os.path.expandvars(item)), recursive=True) for item in split_words(spec)}
    missing = [item for item, found in matches.items() if not found]
    if missing:
        return None, f"path not found: {', '.join(missing)}"
    problems = []
    size = tree_size([path for found in matches.values() for path in found], problems)
    return (None, f"{len(problems)} entries could not be read, for example {problems[0]}") if problems else (size, "")


def measure_on_remote(spec):
    """Measure on the --ssh host by running this same script there, so the rules are identical."""
    with open(os.path.abspath(__file__), encoding="utf-8") as handle:
        source = handle.read()
    code, out, err = run_command(["python3", "-", REMOTE_SIZE_COMMAND, spec], input_text=source, timeout=SIZE_TIMEOUT_S)
    try:
        size, why = json.loads(out.strip().splitlines()[-1])
    except (IndexError, ValueError, TypeError):
        return None, (f"could not measure on {REMOTE['host']} ({last_line(err)}); it needs Python 3.6 or newer there. "
                      f"You can write the size instead, such as 7500 GB")
    return size, why


def resolve_size(spec, cache):
    """(bytes, why-missing) of a value that is either a size ('7500 GB') or paths and globs."""
    if not spec:
        return None, "not set"
    if spec not in cache:
        value = parse_quantity(spec, SIZE_UNITS)
        if value is not None:
            cache[spec] = (value, "")
        else:
            print(f"  measuring {spec}" + (f" on {REMOTE['host']}" if REMOTE["host"] else "") + " ...", flush=True)
            cache[spec] = measure_on_remote(spec) if REMOTE["host"] else measure_paths(spec)
    return cache[spec]


# --- Metrics ---

def total_size(specs, sizes):
    """(bytes, why-missing) of several values: sizes are added; each path or glob is measured once (and cached), and
    one inside another listed folder is not counted again."""
    specs = [spec for spec in specs if spec]
    given = [parse_quantity(spec, SIZE_UNITS) for spec in specs]
    paths = sorted({path for spec, value in zip(specs, given) if value is None for path in split_words(spec)})
    total = sum(value for value in given if value is not None)
    for path in paths:
        if not any(path.startswith(other.rstrip("/") + "/") for other in paths):
            size, why = resolve_size(path, sizes)
            if size is None:
                return None, why
            total += size
    return total, ""


def component_totals(sim, sizes):
    """Sums over the components: grid points, complexity, and for one chunk the scientific output and one restart
    set (bytes). Each is None, with the reason, when a component lacks it."""
    why, components = {}, []
    for name, comp in sim["components"].items():
        gc = comp["horizontal_points"] * comp["levels"] if comp["horizontal_points"] and comp["levels"] else None
        if gc is None:
            why.setdefault("grid_points", f"set {name}.grid and {name}.levels")
        vc, missing = comp["prognostic_variables"], f"set {name}.prognostic_variables (or {name}.restart, grid and levels)"
        if vc is None and comp["restart"] and gc:
            restart, reason = total_size([comp["restart"]], sizes)     # Guide, Tier 3 point 1.2: restart size / (G x 8 B)
            vc = restart / gc / 8.0 if restart else None
            if restart is None:
                missing = f"{name}.restart: {reason}"
        if vc is None:
            why.setdefault("complexity", missing)
        components.append({"name": name, "grid": comp["grid"], "horizontal_points": comp["horizontal_points"],
                           "levels": comp["levels"], "grid_points": gc, "complexity": vc,
                           "estimated": comp["prognostic_variables"] is None and vc is not None,
                           "processes": comp["executable"][1] if comp["executable"] else None})
    complexity = total_or_none([c["complexity"] for c in components])
    out = {"why": why, "components": components, "grid_points": total_or_none([c["grid_points"] for c in components]),
           "complexity": None if complexity is None else int(round(complexity))}
    for key in ("data_output", "restart"):
        lacking = [name for name, comp in sim["components"].items() if not comp[key]]
        out[key], reason = (None, f"set {lacking[0]}.{key}") if lacking else total_size(
            [comp[key] for comp in sim["components"].values()], sizes)
        if out[key] is None:
            why[key] = reason
    return out


def memory_of_files(sim, sizes):
    """(Mi, why-missing) for Memory Bloat: memory for instructions, executable size x processes. Guide, Tier 3 point 4."""
    executables = [c["executable"] for c in sim["components"].values() if c["executable"]] + sim["executables"]
    if not executables:
        return None, "optional: set <component>.executable, and executables for I/O servers"
    instructions = 0.0
    for path, processes in executables:
        size, why = resolve_size(path, sizes)
        if size is None:
            return None, f"executable {path}: {why}"
        instructions += size * processes
    return instructions, ""


def energy_of_jobs(jobs, idle_power_w):
    """Total and dynamic energy in MJ of a set of jobs, and how many jobs have no reading."""
    measured = [j for j in jobs if j["energy_j"] is not None]
    short = [j["elapsed"] < SHORT_JOB_S for j in jobs if j["energy_j"] is None]
    total = sum(j["energy_j"] for j in measured) / 1e6
    idle = None if idle_power_w is None else sum(idle_power_w * j["energy_node_s"] for j in measured) / 1e6
    return {"total": total, "dynamic": None if idle is None else total - idle,
            "missing": short.count(False), "short": short.count(True)}


def put(record, metric, value, reason=""):
    """Store a metric and, if it is missing, why."""
    record[metric] = value
    if value is None and reason:
        record["why"][metric] = reason


def job_sizes(jobs):
    return collections.Counter(f"{j['cores']} cores + {j['gpus']} GPUs" if j["gpus"] else str(j["cores"]) for j in jobs)


def evaluate_simulation(sim, machine, site, sizes):
    """All per-simulation metrics; each is None when not available, with the reason in 'why'. Inputs per chunk
    (years, output, memory, size) come from one chunk; totals and ratios from all jobs of the simulation."""
    jobs, notes = site.fetch(sim)
    for job in jobs:              # Slurm says COMPLETED, but the model failed (e.g. a workflow manager that exits 0)
        if job["id"] in sim["failed_job_ids"] and job["kind"] == "completed":
            job["kind"], job["state"] = "failed", job["state"] + " (failed_jobs)"
    unknown = sorted(sim["failed_job_ids"] - {j["id"] for j in jobs})
    if unknown:
        notes.append(f"failed_jobs not among the jobs of the simulation: {', '.join(unknown)}")
    chunk = next((j for j in jobs if sim["chunk_job"] in (j["id"], j["id"].split("_")[0])), None) or next(
        iter(site.fetch({"job_ids": [sim["chunk_job"]]})[0]), None)
    missing_chunk = f"chunk_job {sim['chunk_job']} is not in the accounting (possibly purged): choose another job"
    if not chunk:
        notes.append(missing_chunk)
    elif chunk["kind"] != "completed":
        notes.append(f"chunk_job {chunk['id']} did not complete normally ({chunk['state']}): choose one that did")
    res = {"name": sim["name"], "platform": machine["name"], "experiment_type": sim["label"], "model": sim["model"],
           "why": {}, "notes": notes, "warnings": [], "jobs": jobs, "energy_source": "", "failed": None}
    completed, failed, active = ([j for j in jobs if j["kind"] == kind] for kind in ("completed", "failed", "active"))
    ran = completed + failed
    if active:
        notes.append(f"{len(active)} jobs are still running or pending and are not counted")
    if sim.get("job_name") and not jobs:
        notes.append(f"no job matches '{sim['job_name']}' since {sim['since']}")
    # Guide, "Targeted CMIP7 simulations": failed runs of a production simulation are Discarded.
    counted = completed if sim["label"] == "Production" else ran
    moved = failed if sim["label"] == "Production" else []
    res.update(n_completed=len(completed), n_failed=len(failed), n_active=len(active))

    # Simulated years: years of one chunk x completed chunks. Typed in the spreadsheet too, but every metric per year
    # needs them. Failed jobs add no years.
    per_chunk = lambda value: None if value is None else value * len(completed)
    years = per_chunk(sim.get("years_per_chunk"))
    put(res, "simulated_years", years if years is None or years > 0 else None,
        "years_per_chunk is not set for this discarded simulation" if years is None else "no completed chunk to count")
    years = res["simulated_years"]

    # Tier 1: core-hours, data output (scientific data only), energy. Tier 2: intensity uses all output.
    put(res, "core_hours", sum(j["core_hours"] for j in counted) if counted else None, "no finished jobs selected")
    core_hours = res["core_hours"]
    totals = component_totals(sim, sizes)                   # one chunk: output and restarts of all components
    bytes_out = totals["data_output"]
    put(res, "data_output_gb", per_chunk(None if bytes_out is None else bytes_out / 1e9), totals["why"].get("data_output", ""))
    # Data Output Intensity counts everything a chunk writes: scientific output, restarts, and all_output (logs, ...)
    everything = [c[k] for c in sim["components"].values() for k in ("data_output", "restart")] + [sim["all_output"]]
    bytes_all, all_why = total_size(everything, sizes) if bytes_out is not None else (None, totals["why"]["data_output"])
    res["all_output_gb"], reason = per_chunk(None if bytes_all is None else bytes_all / 1e9), f"needs data output: {all_why}"
    if bytes_all is not None and totals["restart"] is None and not sim["all_output"]:
        notes.append("Data Output Intensity is a lower bound: neither restarts nor all_output are set")
    all_gb = res["all_output_gb"]
    put(res, "data_output_intensity", all_gb / core_hours if all_gb is not None and core_hours else None, reason)
    evaluate_energy(sim, machine, site, counted, res)

    # Tier 2: throughput, with the jobs taken as running one after the other. QSYPD adds the scheduler's queue time
    # (start - eligible, or - submitted) to the run time of completed jobs; RSYPD also counts failed jobs.
    ready = lambda job: job["submit"] if job["eligible"] is None else job["eligible"]
    queued = lambda job: max(0, job["start"] - ready(job)) if job["start"] is not None and ready(job) is not None else 0
    res["sec_run"] = sum(j["elapsed"] for j in completed) or None
    res["sec_queue"] = sum(j["elapsed"] + queued(j) for j in completed) or None
    res["sec_span"] = sum(j["elapsed"] + queued(j) for j in ran) or None
    for metric, key in (("sypd", "sec_run"), ("qsypd", "sec_queue"), ("rsypd", "sec_span")):
        put(res, metric, years * 86400.0 / res[key] if years and res[key] else None,
            "needs simulated years and at least one completed job")
    res["sizes"] = job_sizes([chunk] if chunk else [])
    put(res, "parallelisation", res["sizes"].most_common(1)[0][0] if res["sizes"] else None, missing_chunk)
    sizes_all = job_sizes(counted)
    if len(sizes_all) > 1:
        notes.append("job sizes vary (" + ", ".join(f"{k}: {v} jobs" for k, v in sizes_all.most_common()) + ")")

    # Tier 3: the two costs are 1 - (reference core-hours per simulated year) / CHSY (Guide, points 2 and 3.1)
    res["chsy"] = chsy = sum(j["core_hours"] for j in completed) / years if completed and years else None
    for metric, key, how in (("data_output_cost", "chsy_no_io", "of the same run with I/O switched off"),
                             ("coupling_cost", "chsy_standalone", "of each component running alone, summed "
                                                                  "(concurrent coupling)")):
        reason = f"optional: set {key}, the core-hours per simulated year {how}"
        if metric == "coupling_cost":
            reason += ", or coupling_cost if you measured it (e.g. with LUCIA)"
        put(res, metric, 1.0 - sim[key] / chsy if sim.get(key) is not None and chsy else None,
            reason if sim.get(key) is None else "needs simulated years and completed jobs")
    if sim.get("coupling_cost") is not None:            # measured by the centre, e.g. with LUCIA
        res["coupling_cost"] = sim["coupling_cost"]
        res["why"].pop("coupling_cost", None)
        notes.append("coupling cost given by the centre")
    for metric in ("grid_points", "complexity"):
        put(res, metric, totals[metric], totals["why"].get(metric, ""))
    res["components"] = totals["components"]
    if any(c["estimated"] for c in totals["components"]):
        notes.append("complexity estimated from restart size")
    restart = (totals["restart"], f"optional: {totals['why'].get('restart', '')}")
    put(res, "memory_bloat", *memory_bloat(site, memory_of_files(sim, sizes), restart, chunk, notes, missing_chunk))
    res["warnings"].extend(implausible_values(sim, res, bytes_out))

    if moved:      # for the Discarded row
        res["failed"] = {"n": len(moved), "core_hours": sum(j["core_hours"] for j in moved), "sizes": job_sizes(moved),
                         "energy": energy_of_jobs(moved, machine.get("idle_power_w")), "energy_source": site.energy_method}
    return res


def implausible_values(sim, res, bytes_out):
    """Warnings for metric values that cannot be right. The values are kept, so the user can check them."""
    found = []
    # Guide, Tier 3 points 2 and 3.1: both are 1 - (reference core-hours) / (core-hours of the run), so they are
    # below 1, and below 0 only if the reference (run without I/O, or standalone components) cost more.
    coupling_key = "coupling_cost" if sim.get("coupling_cost") is not None else "chsy_standalone"
    for metric, label, reference, key in (("coupling_cost", "Coupling Cost", "the standalone components", coupling_key),
                                          ("data_output_cost", "Data Output Cost", "the run without I/O", "chsy_no_io")):
        value = res[metric]
        if value is not None and value >= 1:
            found.append(f"{label} is {value:.2f}, but the Guide defines it as 1 minus a ratio of core-hours, "
                         f"so it is below 1: check {key}")
        elif value is not None and value < 0:
            found.append(f"{label} is {value:.2f}: it is negative only if {reference} cost more core-hours "
                         f"than the run itself: check {key}")
    if res["memory_bloat"] is not None and res["memory_bloat"] < 0:
        found.append(f"Memory Bloat is {res['memory_bloat']:.2f}: the model used less memory than its executables "
                     f"take: check executables (path:processes) in [simulation {sim['name']}]")
    for comp in res["components"]:
        if comp["estimated"] and comp["complexity"] < 1:
            found.append(f"the complexity of {comp['name']} estimated from its restart is {comp['complexity']:.2f}, "
                         f"below one variable: check {comp['name']}.restart, or set {comp['name']}.prognostic_variables")
        elif comp["estimated"] and comp["complexity"] > MAX_ESTIMATED_COMPLEXITY:
            found.append(f"the complexity of {comp['name']} estimated from its restart is {comp['complexity']:.0f}, "
                         f"more than {MAX_ESTIMATED_COMPLEXITY} variables: its restart is probably not gridded fields "
                         f"(e.g. a vegetation model's state). Set {comp['name']}.prognostic_variables")
    if bytes_out == 0 and sim["label"] != "Discarded":
        found.append("Data Output is 0 GB: check that data_output points to the scientific output")
    return found


def evaluate_energy(sim, machine, site, counted, res):
    """Guide, Tier 1 point 5. Dynamic energy goes in the sheet, total energy in the comments."""
    why, notes = res["why"], res["notes"]
    res["energy_mj"] = res["energy_total_mj"] = None
    if sim.get("energy") is not None or sim.get("energy_total") is not None:
        res["energy_source"] = sim.get("energy_source") or "provided by the centre, method not stated"
        if sim.get("energy") is not None:
            res["energy_mj"] = sim["energy"] / 1e6
        else:
            why["energy_mj"] = "only energy_total is given; set energy (dynamic), or idle_power_w"
        if sim.get("energy_total") is not None:
            res["energy_total_mj"] = sim["energy_total"] / 1e6
        return
    if not counted:
        why["energy_mj"] = "no finished jobs selected"
        return
    energy = energy_of_jobs(counted, machine.get("idle_power_w"))
    if energy["short"]:
        notes.append(f"{energy['short']} jobs shorter than {SHORT_JOB_S} s have no energy reading and count as zero")
    if energy["missing"]:
        cause = ("Slurm has no energy plugin on this machine (AcctGatherEnergyType=none)" if site.energy_plugin == "none"
                 else f"{energy['missing']} of {len(counted)} jobs have no energy in accounting")
        why["energy_mj"] = f"{cause}. If you have another source, set energy = ... MJ and energy_source = ..."
        return
    res["energy_source"] = site.energy_method
    res["energy_total_mj"] = energy["total"]
    if energy["dynamic"] is None:
        why["energy_mj"] = (f"total energy is known ({energy['total']:.1f} MJ) but the Guide asks for dynamic energy: "
                            f"set idle_power_w in [machine {machine['name']}]")
    elif energy["dynamic"] <= 0:
        why["energy_mj"] = (f"dynamic energy would be negative: the jobs draw less than idle_power_w = "
                            f"{machine['idle_power_w']:g} W per node. Either idle_power_w is too high or the energy "
                            f"readings are incomplete")
    else:
        res["energy_mj"] = energy["dynamic"]
    powers = [(j["id"], j["energy_j"] / j["energy_node_s"]) for j in counted
              if j["energy_j"] is not None and j["energy_node_s"]]
    idle = machine.get("idle_power_w")
    low = [(i, p) for i, p in powers if idle and p < idle]
    if low:
        res["warnings"].append(f"{len(low)} jobs draw less than idle_power_w = {idle:g} W per node ({examples(low)}). "
                               f"A node cannot use less than idle, so either some nodes have no energy readings "
                               f"(compare with sacct, step by step) or idle_power_w is too high")
    wrong = [j["id"] for j in counted if j.get("energy_from") == "implausible"]
    if wrong:
        notes.append(f"{len(wrong)} jobs have a whole-job energy reading above {MAX_JOB_POWER_RATIO:g} times the power "
                     f"per node of their model steps, which cannot be right: their model steps are used "
                     f"(job {', '.join(wrong[:3])}{' ...' if len(wrong) > 3 else ''})")
    if any(j["partial_node"] for j in counted):
        notes.append("some jobs did not use whole nodes: Slurm energy is per node, so it includes other jobs")
    if any(j["gpus"] for j in counted) and site.energy_plugin == "rapl":
        notes.append("jobs use GPUs but RAPL only measures CPU and DRAM, so GPU energy is not included")


def examples(job_powers, limit=3):
    """'job 123: 163 W, job 456: 90 W ...' for a list of (job ID, watts per node)."""
    text = ", ".join(f"job {i}: {p:.0f} W" for i, p in job_powers[:limit])
    return text + (" ..." if len(job_powers) > limit else "")


def memory_bloat(site, instructions, restart, chunk, notes, missing_chunk):
    """Guide, Tier 3 point 4: (Mr - Mi) / Mo, with Mr the memory in use of the chunk from Slurm and Mo the restart.
    Returns (value, why-missing); instructions and restart are (bytes, why-missing)."""
    if not chunk or not chunk["memory_bytes"]:
        return None, chunk["memory_reason"] if chunk else missing_chunk
    for value, why in (restart, instructions):
        if not value:
            return None, why or "the restart size is 0"
    if site.uses_pss:
        notes.append("Slurm reports PSS, not RSS (UsePss): Memory Bloat subtracts more instructions than PSS holds")
    return (chunk["memory_bytes"] - instructions[0]) / restart[0], ""


# --- Aggregation: one row per platform + experiment type + model ---

def strict_sum(items, key):
    """(sum, why). A partial total would mislead, so one missing value blanks it."""
    for item in items:
        if item[key] is None:
            return None, f"{item['name']}: {item['why'].get(key, 'not available')}"
    return (sum(item[key] for item in items), "") if items else (None, "")


def strict_ratio(items, key, seconds_key):
    """Simulated years per day of several simulations: a ratio of sums, not a mean of ratios."""
    for item in items:
        if not item["simulated_years"] or not item[seconds_key]:
            return None, f"{item['name']}: {item['why'].get(key, 'not available')}"
    if not items:
        return None, ""
    return sum(i["simulated_years"] for i in items) * 86400.0 / sum(i[seconds_key] for i in items), ""


def first_why(items, key, default=""):
    return next((f"{i['name']}: {i['why'][key]}" for i in items if key in i["why"]), default)


def median_known(items, key):
    values = known(item[key] for item in items)
    return (statistics.median(values), "") if values else (None, first_why(items, key))


def aggregate(results, cfg):
    """One row per setup (platform + experiment type + model), as in the spreadsheet."""
    groups = {}
    for res in results:
        key = (res["platform"], res["experiment_type"], res["model"])
        groups.setdefault(key, {"own": [], "failed": []})["own"].append(res)
        if res["failed"]:
            groups.setdefault((res["platform"], "Discarded", res["model"]), {"own": [], "failed": []})["failed"].append(res)
    return [build_row(key, group, cfg) for key, group in groups.items()]


def build_row(key, group, cfg):
    platform, label, model_name = key
    own, from_failed = group["own"], [r["failed"] for r in group["failed"]]
    row = {"platform": platform, "experiment_type": label, "model": model_name, "why": {}}
    why = row["why"]
    for metric in ("simulated_years", "data_output_gb"):
        put(row, metric, *strict_sum(own, metric))

    row["core_hours"], reason = strict_sum(own, "core_hours")
    if row["core_hours"] is None and own:
        why["core_hours"] = reason
    elif from_failed:
        row["core_hours"] = (row["core_hours"] or 0.0) + sum(f["core_hours"] for f in from_failed)

    energies = fill_energy(row, own, from_failed)
    put(row, "energy_total_mj", energies["total"], why.get("energy_mj", "not known"))
    for metric, seconds in (("sypd", "sec_run"), ("qsypd", "sec_queue"), ("rsypd", "sec_span")):
        put(row, metric, *strict_ratio(own, metric, seconds))
    sizes = sum((item["sizes"] for item in own + from_failed), collections.Counter())
    put(row, "parallelisation", sizes.most_common(1)[0][0] if sizes else None, first_why(own, "parallelisation"))

    outputs, own_hours = [i["all_output_gb"] for i in own], sum(i["core_hours"] or 0 for i in own)
    computable = own and None not in outputs and row["core_hours"] and own_hours
    put(row, "data_output_intensity", sum(outputs) / own_hours if computable else None)
    if own and (None in outputs or not row["core_hours"]):
        why["data_output_intensity"] = next((i["why"]["data_output_intensity"] for i in own
                                             if "data_output_intensity" in i["why"]), "not known for failed jobs")
    for metric in ("data_output_cost", "coupling_cost", "memory_bloat"):
        put(row, metric, *median_known(own, metric))
    source = (own or group["failed"])[0]                   # the same model: its grid and complexity
    row["components"] = source["components"]
    for metric in ("grid_points", "complexity"):
        put(row, metric, source[metric], own[0]["why"].get(metric, "") if own else "")
    chsy = [(i["chsy"], i["simulated_years"]) for i in own]
    put(row, "chsy", sum(c * y for c, y in chsy) / sum(y for _, y in chsy) if chsy and all(c for c, _ in chsy) else None,
        "needs simulated years and completed jobs")

    if not own:
        for metric in ["simulated_years", "chsy"] + [key for key, _, tier, _ in METRICS if tier]:
            if row.get(metric) is None:
                why[metric] = "not known for failed jobs of production simulations"
    row["comments"] = build_comments(row, own, group, cfg, energies)
    return row


def fill_energy(row, own, from_failed):
    """Dynamic energy (the metric) and total energy (for the comments) of a row."""
    why = row["why"]
    row["energy_mj"], reason = strict_sum(own, "energy_mj")
    total, _ = strict_sum(own, "energy_total_mj")
    if own and row["energy_mj"] is None:
        why["energy_mj"] = reason
    sources = [i["energy_source"] for i in own if i["energy_source"]]
    for failed in from_failed:
        energy = failed["energy"]
        if energy["missing"]:
            row["energy_mj"], total = None, None
            why["energy_mj"] = f"{energy['missing']} failed jobs have no energy in accounting"
            continue
        sources.append(failed["energy_source"])
        if not own or row["energy_mj"] is not None:
            if energy["dynamic"] is None:
                row["energy_mj"] = None
                why["energy_mj"] = "total energy is known but idle_power_w is not set"
            elif "energy_mj" not in why:
                row["energy_mj"] = (row["energy_mj"] or 0.0) + energy["dynamic"]
        if total is not None or not own:
            total = (total or 0.0) + energy["total"]
    if row["energy_mj"] is not None and row["energy_mj"] <= 0:
        row["energy_mj"] = None
        why["energy_mj"] = "failed jobs have no usable energy reading, or idle_power_w is too high"
    return {"total": total, "sources": sorted(set(sources))}


def build_comments(row, own, group, cfg, energies):
    """General comments: what the Guide asks for besides the metrics (total energy, its source), then the caveats."""
    parts = []
    if energies["total"] is not None:
        parts.append(f"total energy (with idle): {energies['total']:.2f} MJ")
    if energies["sources"]:
        parts.append("energy source: " + ", ".join(energies["sources"]))
    idle = cfg["machines"][row["platform"]].get("idle_power_w")
    if idle is not None and energies["sources"]:
        parts.append(f"idle power: {idle:g} W/node")
    if row["chsy"]:
        parts.append(f"CHSY: {row['chsy']:.2f} core-hours per simulated year")
    lost = [i["failed"] for i in own if i["failed"]]
    if lost:
        hours = sum(f["core_hours"] for f in lost)
        parts.append(f"failed jobs: {sum(f['n'] for f in lost)} ({hours:.2f} core-hours), in the Discarded row")
    if group["failed"]:
        parts.append(f"includes failed jobs of production simulations: {sum(r['failed']['n'] for r in group['failed'])}")
    notes = list(dict.fromkeys(note for item in own for note in item["notes"]))
    return "; ".join(parts + notes + [f"cpmip_collect {TOOL_VERSION}, Guide {GUIDE_VERSION}"])


# --- Output ---

def cell(row, key, spec):
    """Text of a value: plain numbers with a fixed number of decimals; text on one line, without
    double quotes, so it can be copied into a spreadsheet cell as it is."""
    value = row.get(key)
    if value is None:
        return ""
    if spec:
        return format(int(round(value)) if spec == "d" else float(value), spec)
    return re.sub(r"\s+", " ", str(value)).strip().replace('"', "'")


def write_results(directory, rows, results):
    """Records of what was measured: per setup (the values to type in), per simulation, and how."""
    os.makedirs(directory, exist_ok=True)
    per_setup = os.path.join(directory, "per_setup.csv")
    columns = [("platform", None), ("experiment_type", None), ("model", None), ("simulated_years", DECIMALS)]
    columns += [(key, spec) for key, _, _, spec in METRICS + [CHSY]] + [("comments", None)]
    with open(per_setup, "w", newline="", encoding="utf-8") as handle:
        csv.writer(handle).writerows([[k for k, _ in columns]] + [[cell(row, k, s) for k, s in columns] for row in rows])

    per_simulation = os.path.join(directory, "per_simulation.csv")
    keys = ["name", "platform", "experiment_type", "model", "n_completed", "n_failed", "n_active", "simulated_years",
            "core_hours", "data_output_gb", "all_output_gb", "energy_mj", "energy_total_mj", "energy_source", "sypd",
            "qsypd", "rsypd", "chsy", "parallelisation", "data_output_intensity", "grid_points", "complexity",
            "data_output_cost", "coupling_cost", "memory_bloat"]
    formats = {key: spec for key, _, _, spec in METRICS}
    formats.update(simulated_years=DECIMALS, all_output_gb=DECIMALS, chsy=DECIMALS)
    with open(per_simulation, "w", newline="", encoding="utf-8") as handle:
        csv.writer(handle).writerows([keys] + [[cell(res, k, formats.get(k)) for k in keys] for res in results])

    provenance = os.path.join(directory, "provenance.json")
    with open(provenance, "w", encoding="utf-8") as handle:
        json.dump(build_provenance(rows, results), handle, indent=1)
    return per_setup, per_simulation, provenance


PATH_TOKEN = re.compile(r"[^\s,;()\"']*/[^\s,;()\"']*")
NOT_A_PATH = re.compile(r"[A-Z][A-Za-z]*/[A-Za-z-]+")      # I/O, W/node, GB/core-hour


def scrub_path(text):
    """Paths can contain user names, so they stay out of the provenance file."""
    return PATH_TOKEN.sub(lambda m: m.group() if NOT_A_PATH.fullmatch(m.group()) else "<path>", text)


def scrub_paths(reasons):
    return {key: scrub_path(text) for key, text in reasons.items()}


def build_provenance(rows, results):
    """How each number was obtained. Has job IDs and raw values, no user names or paths."""
    job_fields = ("id", "name", "state", "kind", "elapsed", "nodes", "cpus", "cores", "core_hours", "gpus", "energy_j", "energy_node_s",
                  "energy_from", "memory_bytes")
    return {
        "tool_version": TOOL_VERSION, "guide_version": GUIDE_VERSION,
        "generated": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        "rows": [dict(row, why=scrub_paths(row["why"])) for row in rows],
        "simulations": [{
            "name": r["name"], "components": r.get("components"),
            "notes": r["notes"], "warnings": [scrub_path(w) for w in r["warnings"]],
            "missing": scrub_paths(r["why"]), "energy_source": r["energy_source"],
            "jobs": [{k: j.get(k) for k in job_fields} for j in r["jobs"]],
        } for r in results],
    }


def setup_label(row):
    return f"{row['platform']} | {row['experiment_type']} | {row['model']}"


def setup_label(row):
    return f"{row['platform']} | {row['experiment_type']} | {row['model']}"


def component_lines(components):
    """One line per component: resolution, complexity and processes, as far as they are known."""
    for c in components:
        show = lambda key, spec=",.0f": cell(c, key, spec) or "-"
        grid = f"{c['grid']} = {show('horizontal_points')} points" if c["grid"] else "grid not set"
        complexity = f"{show('complexity', '.1f')} (estimated)" if c["estimated"] else show("complexity")
        yield (f"{c['name']}: {grid} x {show('levels')} levels = {show('grid_points')} grid points; "
               f"complexity {complexity}; parallelisation {show('processes')} processes")


def print_report(rows, results):
    """Every metric per setup, by tier, or the reason when it is missing."""
    for res in results:
        print(f"\nSimulation {res['name']}: {res['n_completed']} completed, {res['n_failed']} failed, "
              f"{res['n_active']} running or pending")
        for note in res["notes"]:
            print(f"  note: {note}")
        for warning in res["warnings"]:
            print(f"  WARNING: {warning}")
    for row in rows:
        print(f"\n=== {setup_label(row)} " + "=" * 20)
        for title, metrics in (("Simulated years (years per chunk x completed chunks)", [("simulated_years", "Simulated Years", 1, DECIMALS)]),
                               ("Tier 1", [m for m in METRICS if m[2] == 1]), ("Tier 2", [m for m in METRICS if m[2] == 2]),
                               ("Tier 3", [m for m in METRICS if m[2] == 3]), ("Not asked by the Guide", [CHSY])):
            print(f"  {title}")
            for key, label, _, spec in metrics:
                text = cell(row, key, spec)
                print(f"    {label:38s} {text or '-':>14s}  {'' if text else row['why'].get(key, '')}")
        if row["components"]:
            print("  Components")
            for line in component_lines(row["components"]):
                print(f"    {line}")
        print(f"  General comments: {row['comments']}")
    count = sum(len(res["warnings"]) for res in results)
    if count:
        print(f"\n{count} WARNING{'S' if count > 1 else ''} above: some values cannot be right. "
              f"Check them before you report them.")


# --- Commands ---

def collect(cfg):
    """Evaluate every simulation and aggregate. Shared by check and run."""
    sites, sizes, results = {}, {}, []
    for sim in cfg["simulations"]:
        machine = cfg["machines"][sim["machine"]]
        print(f"Reading accounting for {sim['name']} ...", flush=True)
        results.append(evaluate_simulation(sim, machine, accounting_for(machine, sites), sizes))
    flag_shared_jobs(results)
    return aggregate(results, cfg), results


def flag_shared_jobs(results):
    """A job in several simulations (workflow wrappers) would be counted more than once."""
    owners = collections.Counter(job["id"] for res in results for job in res["jobs"])
    for res in results:
        count = sum(owners[job["id"]] > 1 for job in res["jobs"])
        if count:
            res["notes"].append(f"{count} jobs also belong to another simulation and are counted more than once; "
                                f"accounting cannot split a job shared by several simulations")


def cmd_check(args):
    rows, results = collect(load_config(args.config))
    print_report(rows, results)
    print(f"\nNothing was saved. To keep a record of these values:  {next_command('run')}")


def cmd_run(args):
    rows, results = collect(load_config(args.config))
    print_report(rows, results)
    files = write_results(args.output, rows, results)
    print("Saved for your records: " + ", ".join(files))
    print(f"Metric definitions: {GUIDELINES}")
    print(f"Issues or doubts: {TASK_TEAM}, {CONTACT}")


def ask(question, default="", required=True, check=None):
    """One question at the terminal; repeats until the answer is valid."""
    suffix = f" [{default}]" if default else (" (optional, Enter to skip)" if not required else "")
    while True:
        try:
            answer = input(f"{question}{suffix}: ").strip() or default
        except EOFError:
            raise CollectorError("input ended before the questions were answered")
        if not answer and required:
            print("  This one is needed.")
        elif answer and check and check(answer):
            print(f"  {check(answer)}")
        else:
            return answer


def one_of(*answers):
    """A check for ask(): the answer must be one of these."""
    return lambda text: None if text.lower() in answers else f"Please answer {', '.join(answers[:-1])} or {answers[-1]}."


def needs_number(text):
    try:
        to_number(text)
    except ValueError:
        return "Please enter a number."
    return None


def needs_job_ids(text):
    errors = []
    parse_job_ids(text, "this list", errors)
    return errors[0] if errors else None


def answer_yes(question):
    return ask(f"{question} (y/n)", "n", check=one_of("y", "n", "yes", "no")).lower().startswith("y")


def ask_value(lines, question, key, check=None):
    """Ask for an optional value; add it to lines if given."""
    value = ask(question, required=False, check=check)
    if value:
        lines.append(f"{key} = {value}")
    return value


def existing_settings(path):
    """Machines, models and simulations already in a settings file, so that init can add a setup to it."""
    parser = configparser.ConfigParser(interpolation=None, inline_comment_prefixes=(";", "#"))
    try:
        parser.read(path, encoding="utf-8")
    except configparser.Error as err:
        raise CollectorError(f"cannot read {path}: {err}")
    found = {"machine": [], "model": [], "simulation": []}
    for title in parser.sections():
        kind, _, name = title.partition(" ")
        if kind in ("machine", "simulation"):
            found[kind].append(name.strip())
        model = parser[title].get("model", "") if kind == "simulation" else ""
        if model and model not in found["model"]:
            found["model"].append(model)
    return found


def needs_grid(text):
    return None if horizontal_points(text) else GRID_HINT


def needs_executables(text, one=False):
    """Check of 'path:processes' entries, separated by commas or spaces; exactly one if one is True."""
    found = parse_executables(text) or []
    if found and (len(found) == 1 or not one):
        return None
    return "write one path:processes, such as ifs.exe:595" if one else \
        "write path:processes for each, separated by commas or spaces, such as ifs.exe:595, nemo.exe:187"


def needs_ratio(text):
    return None if parse_ratio(text) is not None else RATIO_HINT[0].upper() + RATIO_HINT[1:] + "."


def ask_tier3(simulation_lines):
    """Tier 3: the script only computes the ratios; Memory Bloat also measures files of the chunk."""
    print("\n--- Tier 3 (press Enter to skip any). CHSY: core-hours per simulated year ---")
    print("Data Output Cost = 1 - (CHSY without I/O) / CHSY, from a rerun with I/O switched off.")
    ask_value(simulation_lines, "CHSY without I/O", "chsy_no_io", needs_number)
    print("Coupling Cost = 1 - (sum of the components' standalone CHSY) / CHSY, or measured (e.g. LUCIA).")
    if not ask_value(simulation_lines, "Coupling cost, if measured (0.26 or 26%)", "coupling_cost", needs_ratio):
        ask_value(simulation_lines, "Sum of the standalone CHSY", "chsy_standalone", needs_number)
    print("Memory Bloat = (memory in use - executables x processes) / restart size.")
    ask_value(simulation_lines, "I/O server executables, as path:processes (e.g. xios.exe:1)", "executables",
              needs_executables)


def in_file(names):
    return f" (in the file: {', '.join(names)})" if names else ""


def cmd_init(args):
    adding = os.path.exists(args.config) and not args.force
    existing = existing_settings(args.config) if adding else {"machine": [], "model": [], "simulation": []}
    if adding:
        try:
            load_config(args.config)
        except CollectorError as err:
            print(f"Note: check will not accept {args.config} as it is. Fix it after this, or start a new file with "
                  f"--force.\n{str(err).split(':', 1)[1].strip()}\n")
    settings = SlurmAccounting({"name": ""})
    print("Answer a few questions; a value in [brackets] is used if you press Enter. What the script does")
    print("not give (institute, machine details, energy mix, model name and type) you type in the spreadsheet.")
    if settings.energy_plugin:
        print(f"This machine reports energy through Slurm with: {settings.energy_plugin}.")
    lines = ["; CPMIP collection settings. Full list of options: cpmip_template.ini", ""]
    if adding:
        lines = []
        print(f"\n{args.config} exists, so this adds a new setup to it. Use --force to start a new file instead.")

    print("\n--- Machine ---")
    default = existing["machine"][0] if existing["machine"] else settings.settings.get("ClusterName", "")
    machine = ask("Machine name" + in_file(existing["machine"]), default)
    if machine not in existing["machine"]:
        lines += [f"[machine {machine}]",
                  f"cores_per_node = {ask('Physical cores per node, without hyperthreads', check=needs_number)}"]
        idle = ask("Idle power per node in W, needed for dynamic energy", required=False, check=needs_number)
        lines += [f"idle_power_w = {idle}" if idle else "; idle_power_w = 250    ; needed for dynamic energy", ""]

    print("\n--- Experiment ---")
    print("A setup is a platform, an experiment type and a model: each model, configuration or resolution")
    print("has its own row in the spreadsheet.")
    model = ask("Model name (e.g. EC-Earth3-SR)" + in_file(existing["model"]))
    name = next(n for n in [model] + [f"{model}-{i}" for i in range(2, 1000)] if n not in existing["simulation"])
    kind = ask("Type: production, tuning or discarded", "production", check=one_of("production", "tuning", "discarded"))
    simulation_lines = [f"[simulation {name}]", f"machine = {machine}", f"model = {model}", f"type = {kind.lower()}"]
    components = [c.lower() for c in split_list(ask("Model components, comma separated: the numerical models only, "
                                                     "not I/O servers (e.g. oifs, nemo)"))]
    simulation_lines.append(f"components = {', '.join(components)}")
    for comp in components:
        simulation_lines += [
            f"{comp}.grid = {ask(f'{comp}: horizontal points, as lon x lat (e.g. 362x292) or a number', check=needs_grid)}",
            f"{comp}.levels = {ask(f'{comp}: vertical levels', check=needs_number)}"]
        ask_value(simulation_lines, f"{comp}: prognostic variables (Complexity; Enter to estimate it from the restart)",
                  f"{comp}.prognostic_variables", needs_number)

    print("\n--- One chunk ---")
    print("A chunk is one job of the simulation. Give one that completed normally: what it simulates and writes")
    print("counts for every completed chunk, and its memory and size are read from it.")
    simulation_lines += [f"chunk_job = {ask('Job ID of the chunk', check=needs_job_ids)}"]
    ask_value(simulation_lines, "Run directory of the chunk (the paths below can be relative to it)", "rundir")
    simulation_lines.append(f"years_per_chunk = {ask('Simulated years of one chunk (e.g. 1/12 for a month)', check=needs_number)}")
    print("Per component, what one chunk writes: folders, files or globs, or a size such as 50 GB.")
    for comp in components:
        simulation_lines.append(f"{comp}.data_output = {ask(f'{comp}: scientific output of one chunk')}")
        ask_value(simulation_lines, f"{comp}: one restart set, for Memory Bloat and Data Output Intensity", f"{comp}.restart")
        ask_value(simulation_lines, f"{comp}: its executable and processes, as path:processes", f"{comp}.executable",
                  lambda text: needs_executables(text, one=True))
    ask_value(simulation_lines, "Anything else one chunk writes (logs, ...), for Data Output Intensity", "all_output")

    print("\n--- All jobs of the simulation ---")
    selection = ask("Job IDs (comma separated), or a job name pattern such as a1b2_*_SIM")
    if re.match(r"^[\d_+,\s]+$", selection):
        simulation_lines.append(f"jobs = {selection}")
    else:
        simulation_lines += [f"job_name = {selection}", f"since = {ask('First day to search for jobs (YYYY-MM-DD)')}"]

    if answer_yes("Do you want to report the Tier 3 metrics as well?"):
        ask_tier3(simulation_lines)
    lines += simulation_lines + [""]
    with open(args.config, "a" if adding else "w", encoding="utf-8", errors="replace") as handle:
        handle.write(("\n" if adding else "") + "\n".join(lines))
    print(f"\n{'Added' if adding else 'Wrote'} [simulation {name}] {'to' if adding else 'in'} {args.config}. "
          f"Next:  {next_command('check')}")


def safe_terminal_output():
    """Accented names must not crash the script on a terminal with a plain C locale."""
    if (sys.stdout.encoding or "").lower().replace("-", "") != "utf8" and hasattr(sys.stdout, "buffer"):
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding=sys.stdout.encoding or "ascii",
                                      errors="replace", line_buffering=True)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == [REMOTE_SIZE_COMMAND]:           # internal: this script running on the --ssh host
        print(json.dumps(measure_paths(argv[1])))
        return 0
    safe_terminal_output()
    parser = argparse.ArgumentParser(description="Measure the CMIP7 CPMIP metrics that come from Slurm accounting and disk usage.")
    parser.add_argument("--version", action="version", version=f"cpmip_collect {TOOL_VERSION} (User Guide {GUIDE_VERSION})")
    commands = parser.add_subparsers(dest="command")
    for name, text in (("init", "create the settings file by answering questions"),
                       ("check", "show what can be measured, without writing anything"),
                       ("run", "measure and write the results")):
        sub = commands.add_parser(name, help=text)
        sub.add_argument("--config", default="cpmip.ini", help="settings file (default: cpmip.ini)")
        sub.add_argument("--ssh", metavar="HOST", help="run on this host through ssh (the settings and results stay here)")
        if name == "init":
            sub.add_argument("--force", action="store_true", help="start a new settings file instead of adding to the existing one")
        if name == "run":
            sub.add_argument("--output", default="cpmip_results", help="results folder (default: cpmip_results)")
    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 1
    try:
        if args.ssh:
            open_remote(args.ssh)
        {"init": cmd_init, "check": cmd_check, "run": cmd_run}[args.command](args)
    except CollectorError as err:
        print(f"\n{err}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
    finally:
        close_remote()
    return 0


if __name__ == "__main__":
    sys.exit(main())
