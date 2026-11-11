#!/usr/bin/env python3
"""
cpmip_collect.py - measure the CMIP7 CPMIP metrics that come from Slurm accounting and disk usage.

The CMIP7 spreadsheet asks for values a modelling centre knows (platform, model, simulated
years, resolution, complexity, ...), which you type in directly, and for values that must be
measured. This script measures the second kind for each setup (platform + experiment type +
model) and writes them in two blocks to paste into the tab "Experiment Metrics": columns F to M
(Tier 1 and 2) and columns P to S (Tier 3 and comments). Definitions: Guidelines, version 1.5.

    python3 cpmip_collect.py init     answer a few questions, creates (or adds to) cpmip.ini
    python3 cpmip_collect.py check    shows what can be measured, writes nothing
    python3 cpmip_collect.py run      writes the results to cpmip_results/

Add --ssh HOST to run it from your laptop against a cluster, for example:

    python3 cpmip_collect.py check --ssh mn5

Needs Python 3.6 or newer and nothing else. It only reads: it never submits jobs and
never changes your files. It uses the network only for --ssh, and only to that host.

Guidelines (metric definitions): https://zenodo.org/records/21258398
CMIP7 Energy Consumption and Carbon Footprint Task Team: https://wcrp-cmip.org/cmip7-task-teams/energy-consumption/
Issues or doubts: energy-carbon-questionnaire@wcrp-cmip.org
CMIP6 CPMIP paper:  https://gmd.copernicus.org/articles/17/3081/2024/gmd-17-3081-2024.html

Maintainers: the spreadsheet columns are defined only in PASTE_BLOCKS. Each metric formula is
in evaluate_simulation() or build_row().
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

# Tab "Experiment Metrics": the measured columns, in two blocks because the centre types in the
# columns before F and N to O (Number of Grid Points, Complexity). (key, label, tier, number format)
PASTE_BLOCKS = [
    ("F", [("core_hours", "Core-Hours", 1, DECIMALS),
           ("data_output_gb", "Data Output [GB]", 1, DECIMALS),
           ("energy_mj", "Energy Consumption [MJ]", 1, DECIMALS),
           ("sypd", "SYPD", 2, DECIMALS),
           ("qsypd", "QSYPD", 2, DECIMALS),
           ("rsypd", "RSYPD", 2, DECIMALS),
           ("parallelisation", "Parallelisation", 2, None),
           ("data_output_intensity", "Data Output Intensity [GB/core-hour]", 2, SMALL_DECIMALS)]),
    ("P", [("data_output_cost", "Data Output Cost", 3, DECIMALS),
           ("coupling_cost", "Coupling Cost", 3, DECIMALS),
           ("memory_bloat", "Memory Bloat", 3, DECIMALS),
           ("comments", "General Comments", 0, None)]),
]
METRICS = [metric for _, block in PASTE_BLOCKS for metric in block]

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
DEFAULT_GATHER_S = 30            # Slurm's default accounting sampling period
OVERLAP_MARGIN_S = 60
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
    "model": {"restart", "executables"},
    "simulation": {"machine", "model", "type", "members", "jobs", "jobs_file", "job_name", "since", "until",
                   "users", "simulated_years", "years_per_job", "data_output", "all_output",
                   "chsy_no_io", "chsy_standalone", "energy", "energy_total", "energy_source"},
}
JOB_ID = r"^\d+(_\d+)?(\+\d+)?$"
MEMBER_KEYS = ("jobs", "jobs_file", "job_name", "data_output", "all_output")


def split_list(text):
    """Split a comma or newline separated value."""
    return [item.strip() for item in re.split(r"[,\n]", text or "") if item.strip()]


def parse_quantity(text, units):
    """'7500 GB' -> 7.5e12 in the base unit; None if the text is not a number with a unit."""
    match = re.match(r"^\s*([0-9]*\.?[0-9]+(?:[eE][+-]?[0-9]+)?)\s*([A-Za-z]+)\s*$", text or "")
    if not match or match.group(2).lower() not in units:
        return None
    return float(match.group(1)) * units[match.group(2).lower()]


def parse_job_ids(text, where, errors):
    """Job IDs from a value; keeps array tasks (123_4), drops heterogeneous suffixes (123+0)."""
    tokens = (text or "").replace(",", " ").split()
    errors.extend(f"{where}: '{t}' is not a job ID" for t in tokens if not re.match(JOB_ID, t))
    return [t.split("+")[0] for t in tokens if re.match(JOB_ID, t)]


def number(section, key, errors, kind=float):
    """Optional numeric value of a section; None if it is absent."""
    raw = section.get(key)
    if raw in (None, ""):
        return None
    try:
        return kind(float(raw)) if kind is int else kind(raw)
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
    errors, cfg = [], {"machines": {}, "models": {}, "simulations": []}
    for title in parser.sections():
        section, kind = parser[title], title.split()[0]
        if kind not in SECTION_KEYS:
            hint = " (type that information in the spreadsheet instead)" if kind in ("institute", "component") else ""
            errors.append(f"[{title}]: unknown section; use machine, model or simulation{hint}")
            continue
        for key in section:
            if key not in SECTION_KEYS[kind]:
                close = difflib.get_close_matches(key, SECTION_KEYS[kind], 1)
                hint = f" (did you mean {close[0]}?)" if close else " (if it is a spreadsheet value, type it there)"
                errors.append(f"[{title}]: unknown setting '{key}'{hint}")
        name = section_title(section, errors) if kind != "simulation" else ""
        if kind == "machine" and name:
            load_machine(section, name, cfg, errors)
        elif kind == "model" and name:
            load_model(section, name, cfg, errors)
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


def load_machine(section, name, cfg, errors):
    values = {"name": name, "accounting_csv": section.get("accounting_csv", ""),
              "cores_per_node": number(section, "cores_per_node", errors, int),
              "idle_power_w": number(section, "idle_power_w", errors)}
    if not values["cores_per_node"] and not values["accounting_csv"]:
        errors.append(f"[{section.name}]: set cores_per_node, the physical cores of one node (without hyperthreads)")
    cfg["machines"][name] = values


def load_model(section, name, cfg, errors):
    """Optional: only the inputs of Memory Bloat. A model without this section is just a name."""
    executables = parse_executables(section.get("executables"))
    if executables is None:
        errors.append(f"[{section.name}] executables: write path:processes for each, separated by commas or "
                      f"spaces, such as /models/ifs.exe:595, /models/nemo.exe:187")
    cfg["models"][name] = {"restart": section.get("restart", ""), "executables": executables or []}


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
        errors.append(f"{where}: set model = NAME, the model name as in the spreadsheet")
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
    if raw.get("simulated_years") and raw.get("years_per_job"):
        errors.append(f"{where}: use simulated_years or years_per_job, not both")
    if not (raw.get("simulated_years") or raw.get("years_per_job")) and label != "Discarded":
        errors.append(f"{where}: set simulated_years (or years_per_job)")
    numbers = {k: number(section, k, errors) for k in ("simulated_years", "years_per_job", "chsy_no_io", "chsy_standalone")}
    energy = {}
    for key in ("energy", "energy_total"):
        energy[key] = parse_quantity(raw.get(key, ""), ENERGY_UNITS)
        if raw.get(key) and energy[key] is None:
            errors.append(f"{where}: {key} = {raw[key]}: write a number with a unit, such as 6615 MJ")
    for member in split_list(raw.get("members")) or [None]:
        sim = dict(raw, **numbers, **energy)
        if member is not None:
            sim.update({key: sim[key].replace("{member}", member) for key in MEMBER_KEYS if key in sim})
        sim.update(name=f"{name}-{member}" if member else name, label=label)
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
    """(joules, node-seconds they cover) of one job component, or (None, 0): the steps that ran
    the model (srun or mpirun) if they have a reading, otherwise the whole job."""
    reading = lambda row: parse_energy(row.get("ConsumedEnergyRaw"))
    node_seconds = lambda row: to_int(row.get("NNodes")) * to_int(row.get("ElapsedRaw"))
    measured = [s for s in steps if s["step"].isdigit() and reading(s) is not None]
    if measured:
        return sum(reading(s) for s in measured), sum(node_seconds(s) for s in measured)
    return (reading(alloc), node_seconds(alloc)) if reading(alloc) is not None else (None, 0)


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
        "gpus": sum(parse_gpus(a.get("AllocTRES")) for a in parts), "energy_j": total_or_none([e for e, _ in energies]),
        "energy_node_s": sum(n for _, n in energies),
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
                "energy_node_s": to_int(row["nodes"]) * elapsed,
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
    matches = {item: glob.glob(os.path.expanduser(os.path.expandvars(item)), recursive=True) for item in split_list(spec)}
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

def model_memory(model, sizes):
    """(Mi, Mo, why-missing) for Memory Bloat: memory for instructions (executable size x processes)
    and ideal memory (one restart set). Guide, Tier 3 point 4."""
    if not model:
        return None, None, "optional: add a [model ...] section with restart and executables"
    restart, why = resolve_size(model["restart"], sizes)
    if restart is None:
        return None, None, f"optional: restart: {why}"
    if not model["executables"]:
        return None, restart, "optional: executables is not set (path:processes of each executable)"
    instructions = 0.0
    for path, processes in model["executables"]:
        size, why = resolve_size(path, sizes)
        if size is None:
            return None, restart, f"executable {path}: {why}"
        instructions += size * processes
    return instructions, restart, ""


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


def evaluate_simulation(sim, machine, site, memory, sizes):
    """All per-simulation metrics; each is None when not available, with the reason in 'why'."""
    jobs, notes = site.fetch(sim)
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
    warn_overlaps(ran, notes)

    # Simulated years: typed in the spreadsheet too, but every metric per year needs them.
    years = sim["years_per_job"] * len(completed) if sim.get("years_per_job") is not None else sim.get("simulated_years")
    put(res, "simulated_years", years if years is None or years > 0 else None,
        "not set for this discarded simulation" if years is None else "no completed job to count")
    years = res["simulated_years"]

    # Tier 1: core-hours, data output (scientific data only), energy. Tier 2: intensity uses all output.
    put(res, "core_hours", sum(j["core_hours"] for j in counted) if counted else None, "no finished jobs selected")
    core_hours = res["core_hours"]
    bytes_out, data_why = resolve_size(sim.get("data_output", ""), sizes)
    put(res, "data_output_gb", None if bytes_out is None else bytes_out / 1e9, f"data_output: {data_why}")
    res["all_output_gb"], reason = res["data_output_gb"], "needs data output and core-hours"
    if sim.get("all_output"):
        bytes_all, all_why = resolve_size(sim["all_output"], sizes)
        res["all_output_gb"] = None if bytes_all is None else bytes_all / 1e9
        reason = reason if bytes_all is not None else f"all_output: {all_why}"
    elif bytes_out is not None:
        notes.append("Data Output Intensity is a lower bound: all_output is not set, so only scientific data counts")
    all_gb = res["all_output_gb"]
    put(res, "data_output_intensity", all_gb / core_hours if all_gb is not None and core_hours else None, reason)
    evaluate_energy(sim, machine, site, counted, res)

    # Tier 2: throughput and parallelisation
    ready = lambda job: job["submit"] if job["eligible"] is None else job["eligible"]
    res["sec_run"] = sum(j["elapsed"] for j in completed) or None
    waits = [j["start"] - ready(j) for j in completed if j["start"] is not None and ready(j) is not None]
    res["sec_queue"] = res["sec_run"] + sum(max(0, w) for w in waits) if res["sec_run"] else None
    begin, end = min(known(ready(j) for j in ran), default=None), max(known(j["end"] for j in ran), default=None)
    res["sec_span"] = end - begin if begin is not None and end is not None and end > begin else None
    for metric, key in (("sypd", "sec_run"), ("qsypd", "sec_queue"), ("rsypd", "sec_span")):
        put(res, metric, years * 86400.0 / res[key] if years and res[key] else None,
            "needs simulated years and at least one completed job")
    res["sizes"] = job_sizes(counted)
    put(res, "parallelisation", res["sizes"].most_common(1)[0][0] if res["sizes"] else None, "no finished jobs selected")
    if len(res["sizes"]) > 1:
        notes.append("job sizes vary (" + ", ".join(f"{k}: {v} jobs" for k, v in res["sizes"].most_common()) + ")")

    # Tier 3: the two costs are 1 - (reference core-hours per simulated year) / CHSY (Guide, points 2 and 3.1)
    res["chsy"] = chsy = sum(j["core_hours"] for j in completed) / years if completed and years else None
    for metric, key, how in (("data_output_cost", "chsy_no_io", "of the same run with I/O switched off"),
                             ("coupling_cost", "chsy_standalone", "of each component running alone, summed "
                                                                  "(concurrent coupling)")):
        reason = f"optional: set {key}, the core-hours per simulated year {how}"
        put(res, metric, 1.0 - sim[key] / chsy if sim.get(key) is not None and chsy else None,
            reason if sim.get(key) is None else "needs simulated years and completed jobs")
    put(res, "memory_bloat", *memory_bloat(site, memory, completed, notes))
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
    for metric, label, reference, key in (("coupling_cost", "Coupling Cost", "the standalone components", "chsy_standalone"),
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
                     f"take: check executables (path:processes) in [model {sim['model']}]")
    speeds = [(m, res[m]) for m in ("sypd", "qsypd", "rsypd")]
    for (fast, a), (slow, b) in zip(speeds, speeds[1:]):
        if a is not None and b is not None and b > a * 1.001:
            found.append(f"{slow.upper()} ({b:.2f}) is higher than {fast.upper()} ({a:.2f}), but waiting can only "
                         f"make it slower: check jobs that overlap in time")
    if bytes_out == 0 and sim["label"] != "Discarded":
        found.append("Data Output is 0 GB: check that data_output points to the scientific output")
    return found


def warn_overlaps(jobs, notes):
    """Jobs of one simulation should run one after the other."""
    timed = sorted((j for j in jobs if j["start"] is not None and j["end"] is not None), key=lambda j: j["start"])
    overlaps = sum(1 for a, b in zip(timed, timed[1:]) if b["start"] < a["end"] - OVERLAP_MARGIN_S)
    if overlaps:
        notes.append(f"{overlaps} jobs overlap in time. If these are ensemble members, list them with "
                     f"members = ... and {{member}} in the job name, or RSYPD will be wrong")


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
    if any(j["partial_node"] for j in counted):
        notes.append("some jobs did not use whole nodes: Slurm energy is per node, so it includes other jobs")
    if any(j["gpus"] for j in counted) and site.energy_plugin == "rapl":
        notes.append("jobs use GPUs but RAPL only measures CPU and DRAM, so GPU energy is not included")


def examples(job_powers, limit=3):
    """'job 123: 163 W, job 456: 90 W ...' for a list of (job ID, watts per node)."""
    text = ", ".join(f"job {i}: {p:.0f} W" for i, p in job_powers[:limit])
    return text + (" ..." if len(job_powers) > limit else "")


def memory_bloat(site, memory, completed, notes):
    """Guide, Tier 3 point 4: (Mr - Mi) / Mo, with Mr the memory in use from Slurm. Returns (value, why-missing)."""
    instructions, restart, why = memory
    used = [j["memory_bytes"] for j in completed if j["memory_bytes"]]
    if not used:
        return None, next((j["memory_reason"] for j in completed if j["memory_reason"]), "no completed job with memory data")
    if instructions is None or not restart:
        return None, why or "the restart size is 0"
    if site.uses_pss:
        notes.append("Slurm reports PSS, not RSS (UsePss): Memory Bloat subtracts more instructions than PSS holds")
    return (statistics.median(used) - instructions) / restart, ""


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


def median_known(items, key):
    values = known(item[key] for item in items)
    if values:
        return statistics.median(values), ""
    return None, next((f"{i['name']}: {i['why'][key]}" for i in items if key in i["why"]), "")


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
    for metric, seconds in (("sypd", "sec_run"), ("qsypd", "sec_queue"), ("rsypd", "sec_span")):
        put(row, metric, *strict_ratio(own, metric, seconds))
    sizes = sum((item["sizes"] for item in own + from_failed), collections.Counter())
    row["parallelisation"] = sizes.most_common(1)[0][0] if sizes else None

    outputs, own_hours = [i["all_output_gb"] for i in own], sum(i["core_hours"] or 0 for i in own)
    computable = own and None not in outputs and row["core_hours"] and own_hours
    put(row, "data_output_intensity", sum(outputs) / own_hours if computable else None)
    if own and (None in outputs or not row["core_hours"]):
        why["data_output_intensity"] = next((i["why"]["data_output_intensity"] for i in own
                                             if "data_output_intensity" in i["why"]), "not known for failed jobs")
    for metric in ("data_output_cost", "coupling_cost", "memory_bloat"):
        put(row, metric, *median_known(own, metric))
    chsy = [(i["chsy"], i["simulated_years"]) for i in own]
    row["chsy"] = sum(c * y for c, y in chsy) / sum(y for _, y in chsy) if chsy and all(c for c, _ in chsy) else None

    if not own:
        for metric, _, tier, _ in METRICS:
            if tier and row.get(metric) is None:
                why.setdefault(metric, "not known for failed jobs of production simulations")
    row["comments"] = build_comments(row, own, group, cfg, energies)
    return row


def fill_energy(row, own, from_failed):
    """Dynamic energy (the sheet column) and total energy (for the comments) of a row."""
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
    """Column S: what the Guide requests but the sheet has no column for, then the caveats."""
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
    """Text of a spreadsheet cell. Text cannot break a paste: no tabs or line breaks, and no
    double quotes, which Google Sheets reads as the start of a cell spanning several lines."""
    value = row.get(key)
    if value is None:
        return ""
    if spec:
        return format(int(round(value)) if spec == "d" else float(value), spec)
    return re.sub(r"\s+", " ", str(value)).strip().replace('"', "'")


def paste_file(first_column, metrics):
    return f"paste_columns_{first_column}_to_{chr(ord(first_column) + len(metrics) - 1)}.tsv"


def write_results(directory, rows, results):
    os.makedirs(directory, exist_ok=True)
    pasted = []
    for first, metrics in PASTE_BLOCKS:
        path = os.path.join(directory, paste_file(first, metrics))
        with open(path, "w", encoding="utf-8") as handle:
            handle.writelines("\t".join(cell(row, k, s) for k, _, _, s in metrics) + "\n" for row in rows)
        pasted.append(path)

    per_simulation = os.path.join(directory, "per_simulation.csv")
    keys = ["name", "platform", "experiment_type", "model", "n_completed", "n_failed", "n_active", "simulated_years",
            "core_hours", "data_output_gb", "all_output_gb", "energy_mj", "energy_total_mj", "energy_source", "sypd",
            "qsypd", "rsypd", "chsy", "parallelisation", "data_output_intensity", "data_output_cost", "coupling_cost",
            "memory_bloat"]
    formats = {key: spec for key, _, _, spec in METRICS}
    formats.update(simulated_years=DECIMALS, all_output_gb=DECIMALS, energy_total_mj=DECIMALS, chsy=DECIMALS)
    with open(per_simulation, "w", newline="", encoding="utf-8") as handle:
        csv.writer(handle).writerows([keys] + [[cell(res, k, formats.get(k)) for k in keys] for res in results])

    provenance = os.path.join(directory, "provenance.json")
    with open(provenance, "w", encoding="utf-8") as handle:
        json.dump(build_provenance(rows, results), handle, indent=1)
    return pasted, per_simulation, provenance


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
                  "memory_bytes")
    return {
        "tool_version": TOOL_VERSION, "guide_version": GUIDE_VERSION,
        "generated": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        "rows": [dict(row, why=scrub_paths(row["why"])) for row in rows],
        "simulations": [{
            "name": r["name"], "notes": r["notes"], "warnings": [scrub_path(w) for w in r["warnings"]],
            "missing": scrub_paths(r["why"]), "energy_source": r["energy_source"],
            "jobs": [{k: j.get(k) for k in job_fields} for j in r["jobs"]],
        } for r in results],
    }


def setup_label(row):
    return f"{row['platform']} | {row['experiment_type']} | {row['model']}"


def print_report(rows, results):
    """Status of every metric, per setup, with the reason when a value is missing."""
    for res in results:
        print(f"\nSimulation {res['name']}: {res['n_completed']} completed, {res['n_failed']} failed, "
              f"{res['n_active']} running or pending")
        for note in res["notes"]:
            print(f"  note: {note}")
        for warning in res["warnings"]:
            print(f"  WARNING: {warning}")
    for row in rows:
        years = cell(row, "simulated_years", DECIMALS) or "not known"
        print(f"\n=== {setup_label(row)} " + "=" * 20)
        print(f"  Simulated years (you type them in column E): {years}")
        for first, metrics in PASTE_BLOCKS:
            print(f"  Columns {first} to {chr(ord(first) + len(metrics) - 1)}")
            for key, label, _, spec in (m for m in metrics if m[0] != "comments"):
                text = cell(row, key, spec)
                print(f"    {label:38s} {text if text else '-':>16s}  {'' if text else row['why'].get(key, '')}")
    count = sum(len(res["warnings"]) for res in results)
    if count:
        print(f"\n{count} WARNING{'S' if count > 1 else ''} above: some values cannot be right. "
              f"Check them before pasting the results.")


# --- Commands ---

def collect(cfg):
    """Evaluate every simulation and aggregate. Shared by check and run."""
    sites, sizes, memory = {}, {}, {}
    results = []
    for sim in cfg["simulations"]:
        machine = cfg["machines"][sim["machine"]]
        if sim["model"] not in memory:
            memory[sim["model"]] = model_memory(cfg["models"].get(sim["model"]), sizes)
        print(f"Reading accounting for {sim['name']} ...", flush=True)
        results.append(evaluate_simulation(sim, machine, accounting_for(machine, sites), memory[sim["model"]], sizes))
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
    print(f"\nNothing was written. When this looks right:  {next_command('run')}")


def cmd_run(args):
    rows, results = collect(load_config(args.config))
    print_report(rows, results)
    pasted, per_simulation, provenance = write_results(args.output, rows, results)
    print(f"\nResults in {args.output}/")
    print("In tab 'Experiment Metrics', each setup has its own row, where you type platform, experiment type,")
    print("model, simulated years, grid points and complexity. The files have one line per setup, in this order:")
    for number, row in enumerate(rows, 1):
        print(f"  {number}. {setup_label(row)}")
    for (first, _), path in zip(PASTE_BLOCKS, pasted):
        print(f"Paste {path} at column {first} of the first of these rows.")
    print("Keep the rows in the order above, or paste line by line. To bring a file in: select the cell, then")
    print("File > Import > Upload, 'Replace data at selected cell', separator Tab. Or copy it from a text editor;")
    print("not from a terminal, which turns tabs into spaces.")
    print(f"Kept for your records: {per_simulation} and {provenance}")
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
        float(text)
    except ValueError:
        return "Please enter a number."
    return None


def needs_job_ids(text):
    errors = []
    parse_job_ids(text, "this list", errors)
    return errors[0] if errors else None


def answer_yes(question):
    return ask(f"{question} (y/n)", "n", check=one_of("y", "n", "yes", "no")).lower().startswith("y")


def ask_value(lines, question, key):
    """Ask for a value the centre may already know; add it to lines if given."""
    value = ask(question, required=False, check=needs_number)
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
    found = {"machine": [], "model": [], "simulation": [], "model sections": set()}
    for title in parser.sections():
        kind, _, name = title.partition(" ")
        if kind in ("machine", "simulation"):
            found[kind].append(name.strip())
        if kind == "model":
            found["model sections"].add(name.strip())
        model = name.strip() if kind == "model" else parser[title].get("model", "") if kind == "simulation" else ""
        if model and model not in found["model"]:
            found["model"].append(model)
    return found


def needs_executables(text):
    return None if parse_executables(text) else "Write path:processes for each executable, such as /models/ifs.exe:595"


def ask_tier3(model, model_lines, simulation_lines):
    """Tier 3: the script only computes the ratios. Model inputs go in model_lines, None if already in the file."""
    print("\n--- Tier 3 metrics (press Enter to skip any) ---")
    print("Data Output Cost: the share of the computing cost caused by writing output. It is")
    print("1 - (CHSY without I/O) / CHSY, where CHSY is core-hours per simulated year, so it needs")
    print("the same experiment run again with I/O switched off.")
    ask_value(simulation_lines, "Core-hours per simulated year of the run without I/O", "chsy_no_io")
    print("\nCoupling Cost: the share of the computing cost lost to coupling and load imbalance. With")
    print("concurrent coupling (components on separate cores, external coupler, MPMD) it is")
    print("1 - (sum of the standalone CHSY of the components) / CHSY. Sequential coupling (components")
    print("take turns on the same cores, SPMD) needs scaling curves: type its value in the spreadsheet.")
    ask_value(simulation_lines, "Sum of the core-hours per simulated year of each component running alone",
              "chsy_standalone")
    print("\nMemory Bloat: (memory in use - executable size x processes) / restart size. Slurm gives the")
    print("memory in use; the script measures the files.")
    if model_lines is None:
        print(f"[model {model}] is already in the settings file: edit restart and executables there.")
        return
    restart = ask("One restart set of all components (folder, glob or a size such as 120 GB)", required=False)
    if restart:
        model_lines += [f"[model {model}]", f"restart = {restart}",
                        f"executables = {ask('Executables, as path:processes, comma separated', check=needs_executables)}",
                        ""]


def in_file(names):
    return f" (in the file: {', '.join(names)})" if names else ""


def cmd_init(args):
    adding = os.path.exists(args.config) and not args.force
    existing = existing_settings(args.config) if adding else {"machine": [], "model": [], "simulation": [],
                                                              "model sections": set()}
    settings = SlurmAccounting({"name": ""})
    print("Answer a few questions; a value in [brackets] is used if you press Enter. Everything the script")
    print("does not measure (institute, machine details, model, resolution, complexity) you type in the")
    print("spreadsheet directly.")
    if settings.energy_plugin:
        print(f"This machine reports energy through Slurm with: {settings.energy_plugin}.")
    lines = ["; CPMIP collection settings. Full list of options: example_cpmip.ini", ""]
    if adding:
        lines = []
        print(f"\n{args.config} exists, so this adds a new setup to it. Use --force to start a new file instead.")

    print("\n--- Machine ---")
    default = existing["machine"][0] if existing["machine"] else settings.settings.get("ClusterName", "")
    machine = ask("Machine name, as in the spreadsheet" + in_file(existing["machine"]), default)
    if machine not in existing["machine"]:
        lines += [f"[machine {machine}]",
                  f"cores_per_node = {ask('Physical cores per node, without hyperthreads', check=needs_number)}"]
        idle = ask("Idle power per node in W, needed for dynamic energy", required=False, check=needs_number)
        lines += [f"idle_power_w = {idle}" if idle else "; idle_power_w = 250    ; needed for dynamic energy", ""]

    print("\n--- Experiment ---")
    print("A setup is a platform, an experiment type and a model: each model, configuration or resolution")
    print("has its own row in the spreadsheet.")
    model = ask("Model name, as in the spreadsheet (e.g. EC-Earth3-SR)" + in_file(existing["model"]))
    name = ask("Simulation name (e.g. historical-r1)" + in_file(existing["simulation"]),
               check=lambda text: f"{text} is already in {args.config}" if text in existing["simulation"] else None)
    selection = ask("Job IDs (comma separated), or a job name pattern such as a1b2_*_SIM")
    kind = ask("Type: production, tuning or discarded", "production", check=one_of("production", "tuning", "discarded"))
    simulation_lines = [f"[simulation {name}]", f"machine = {machine}", f"model = {model}", f"type = {kind.lower()}"]
    if re.match(r"^[\d_+,\s]+$", selection):
        simulation_lines.append(f"jobs = {selection}")
    else:
        simulation_lines += [f"job_name = {selection}", f"since = {ask('First day to search for jobs (YYYY-MM-DD)')}"]
    simulation_lines += [f"simulated_years = {ask('Simulated years', check=needs_number)}",
                         f"data_output = {ask('Folder with the scientific output, or a size such as 7500 GB')}"]
    everything = ask("Folder with everything the run wrote (output, restarts, logs), for Data Output Intensity",
                     required=False)
    if everything:
        simulation_lines.append(f"all_output = {everything}")

    model_lines = None if model in existing["model sections"] else []
    if answer_yes("Do you want to report the Tier 3 metrics as well?"):
        ask_tier3(model, model_lines, simulation_lines)
    lines += (model_lines or []) + simulation_lines + [""]
    with open(args.config, "a" if adding else "w", encoding="utf-8", errors="replace") as handle:
        handle.write(("\n" if adding else "") + "\n".join(lines))
    print(f"\n{'Added to' if adding else 'Wrote'} {args.config}. Next:  {next_command('check')}")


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
