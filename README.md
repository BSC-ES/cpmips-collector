# cpmips-collector

Developed at the Barcelona Supercomputing Center for the [CMIP7 Energy Consumption and Carbon Footprint Task Team](https://wcrp-cmip.org/cmip7-task-teams/energy-consumption/). It collects the CMIP7 CPMIP metrics that come from job accounting and disk usage, as defined in the [Guidelines v1.5](https://zenodo.org/records/21258398). One Python file (3.6 or newer), nothing to install. It only reads: it submits no jobs and changes no files.

Institute, machine, energy mix and model details go straight into the Task Team spreadsheet. This tool gives the measured metrics.

## Quick start

```sh
python3 cpmip_collect.py init    # asks a few questions, writes cpmip.ini
python3 cpmip_collect.py check   # prints the metrics by tier, or why one is missing
python3 cpmip_collect.py run     # the same, and saves cpmip_results/
```

- **Where:** on a login node of the cluster, or from your laptop with `--ssh HOST`. Over ssh, accounting and file sizes are read on the cluster, settings and results stay on the laptop.
- **More setups:** run `init` again to add another model, configuration or simulation to `cpmip.ini` (`--force` starts over). Use one file per cluster.
- **Results:** `run` writes `per_setup.csv` and `details.json`, with where each value came from.

## What you provide

Every option, with the metrics it feeds, is in `cpmip_template.ini`.

| Per | You give |
|---|---|
| Machine | physical cores per node, idle power per node |
| Simulation | model, type (`production`, `tuning`, `discarded`), components with grid, levels and prognostic variables |
| One chunk | one completed job, its run directory, the years it simulates; per component its output, one restart set, `executable:processes` |
| All jobs | job IDs or a job name pattern, all ensemble members included |
| Optional | CHSY without I/O, CHSY of the standalone components or a measured coupling cost, energy from another tool |

## Choices the tool makes

- **Chunks:** what one chunk simulates and writes is multiplied by the number of completed jobs. For chunks of different lengths, give the average; fractions such as `1/12` work.
- **Cores:** allocated physical cores, so hyperthreads are not counted.
- **Failed jobs:** they stay in their simulation's row. They count in core-hours, energy and RSYPD, but not in simulated years. If Slurm says `COMPLETED` but the model crashed, list the job in `failed_jobs`.
- **Energy:** the whole job's. If Slurm's whole-job value is implausible (over 1.5 × the power per node of the model steps), the steps are used, and `check` says so.
- **QSYPD and RSYPD:** they assume the jobs ran one after another.
- **Data output:** it is measured when you run the tool. If the output was moved, write its size instead, such as `50 GB`. Paths cannot contain spaces.
- **Memory Bloat:** it uses the chunk job's memory, one restart set and the executables. If the model code is in shared libraries, add them to `executables`; an example is EC-Earth4's `libarpifs.SP.so`.
- **Complexity:** without `prognostic_variables`, it is estimated from the restart size. That fails for state that is not on a grid, such as LPJ-GUESS's.
- **Workflow wrappers:** a job that runs several simulations cannot be split, and `check` warns about it.

## Other schedulers

Export the accounting to CSV and set `accounting_csv = file.csv` under `[machine ...]`.

- Columns: `job_id, state, submit, start, end, nodes, cores`.
- Optional columns: `job_name, eligible, gpus, energy_j, memory_bytes`.
- Times are written as `YYYY-MM-DDTHH:MM:SS`, states use the Slurm names, and cores are physical cores.

## More

- [Guidelines v1.5](https://zenodo.org/records/21258398) · [Task Team](https://wcrp-cmip.org/cmip7-task-teams/energy-consumption/) · [Acosta et al. 2024, GMD](https://gmd.copernicus.org/articles/17/3081/2024/gmd-17-3081-2024.html)
- Questions: energy-carbon-questionnaire@wcrp-cmip.org
- License: MIT, see `LICENSE`.
- Code: the reported metrics are `METRICS`; the formulas are in `evaluate_simulation()` and `build_row()`.
