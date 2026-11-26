# cpmips-collector

Measures the CMIP7 CPMIP metrics (Guidelines v1.5) that come from Slurm accounting and disk usage, for the Task Team spreadsheet. One file, Python 3.6 or newer, nothing to install. It only reads: it does not submit jobs or change your files, and it uses the network only if you ask for `--ssh`.

What the script does not give (institute, machine details and energy mix, model name and type) you type in the spreadsheet directly.

## Use

Run it on a login node of the machine where the simulations ran, or from your laptop with `--ssh` (below).

```sh
python3 cpmip_collect.py init     # a few questions, creates cpmip.ini
python3 cpmip_collect.py check    # measures and prints the values, or why one is missing
python3 cpmip_collect.py run      # the same, and saves them in cpmip_results/
```

The report lists, for each setup (platform + experiment type + model), the metrics by tier: Simulated Years, Total Core-Hours, Total Data Output, Dynamic and Total Energy Consumption (Tier 1); SYPD, QSYPD, RSYPD, Parallelisation, Data Output Intensity and Number of Grid Points (Tier 2); Complexity, Data Output Cost, Coupling Cost and Memory Bloat (Tier 3); and a general comment with what the Guide asks for besides (total energy and its source). It also gives CHSY, core-hours per simulated year, and per component its resolution, complexity and processes.

`run` saves the same values in `per_setup.csv`, one row per setup, and `provenance.json` with the details: per simulation its values and jobs, and where each value came from. They are for your records and stay with you.

To add another setup, such as another model, configuration or resolution, or more simulations, run `init` again. It adds to the existing `cpmip.ini` and keeps what is there; `init --force` starts a new file instead. Use one settings file per cluster. All options, and the metrics each one feeds, are in `cpmip_template.ini`.

## From your laptop

Add `--ssh HOST` to any command, where `HOST` is what you would type after `ssh`:

```sh
python3 cpmip_collect.py check --ssh mn5
python3 cpmip_collect.py run --ssh user@login.cluster.org
```

- `cpmip.ini` and the results stay on your laptop. Accounting and file sizes are read on the cluster.
- Paths in `cpmip.ini` such as `data_output`, `restart` and `executable` are paths on the cluster. `jobs_file` and `accounting_csv` are on your laptop.
- If you log in with a password or a second factor, you are asked once.
- Measuring folders needs Python 3.6 or newer on the cluster. Without it, write the sizes instead, such as `data_output = 7500 GB`.

## What you provide

| Once per | You give |
|---|---|
| Machine | physical cores per node, idle power per node |
| Simulation | machine and model names, type; its components (the numerical models, not I/O servers), each with its horizontal points, vertical levels and number of prognostic variables |
| One chunk of it | the ID of one job that completed normally, its run directory, the years it simulates; per component, the scientific output it writes, one restart set and its executable with its processes |
| All its jobs | job IDs or a job name pattern, all ensemble members included |
| Tier 3 (optional) | core-hours per simulated year without I/O, and of the standalone components; the executables of I/O servers with their processes |

The script adds up the components: grid points (points × levels), complexity, output and restarts. A chunk is one job of the simulation. What one chunk simulates and writes is multiplied by the number of completed chunks found; its memory and size are read from that job. Paths of the chunk (output, restarts, executables) can be relative to its run directory.

A grid is given as its number of horizontal points, or as lon x lat such as `362x292`.

The script measures the rest. A metric that cannot be obtained stays blank, and `check` says why.

## Good to know

- **Experiment types and failed jobs.** The type (`production`, `tuning` or `discarded`) classifies the whole simulation, as in the Guide, and gives the row it goes to. A *discarded* simulation is one that was thrown away, not a failed job of a simulation that was then completed. Jobs that failed, timed out or were cancelled after starting stay in their simulation's row, whatever its type: they count in Core-Hours ("consumed by the experiment"), energy, Data Output Intensity and RSYPD ("workflow errors"), and the general comment says how many there were. They add no simulated years, so SYPD, QSYPD and CHSY use the completed jobs only. If a workflow manager ends the job normally when the model crashed (EC-Earth4's ScriptEngine does), Slurm says `COMPLETED`: list those jobs in `failed_jobs` so they count as failed.
- **Energy.** The sheet asks for dynamic energy, which is the job's energy minus idle power × nodes × time. `idle_power_w` is the known idle power of a node, or what a job that does nothing consumes (Guide, Energy profiling). Total energy and the measurement method are in the general comment. Energy is that of the whole job, as the core-hours: all its nodes for all its time, whatever the launcher. Slurm sometimes records a whole-job value that cannot be right; when it is more than 1.5 times the power per node of the job steps that ran the model (`srun` or `mpirun`), those steps are used instead and `check` says so. Steps can be broken too (a step that draws less than 50 W per node, as an `mpirun` daemon of a job cancelled before the model started); then the whole job is kept. With Open MPI's `mpirun`, the model step (`orted`) leaves out the first node, whose ranks run in the `batch` step, so that step is added.
- **Cores** are allocated physical cores: hyperthreads are not counted, and idle cores of a node you hold are. If nodes are shared between jobs on a machine with hyperthreading on, core-hours can be up to twice too high.
- **Data output** is the scientific data one chunk writes, measured when you run the script and multiplied by the completed chunks. If it was already moved or deleted, write its size instead: `data_output = 50 GB`. For Data Output Intensity, the restarts and `all_output` (logs, ...) are added to it, each file counted once. Paths cannot contain spaces: separate them with spaces or commas.
- **Chunks of different lengths**, such as monthly chunks: give their average as `years_per_chunk`, so that it times the number of chunks is the simulated time. A fraction is accepted, such as `1/12` or `59/730` for January and February.
- **Ensembles.** One simulation can hold several members: list the jobs of all of them. Each completed job counts as one chunk.
- **QSYPD and RSYPD** take the jobs as running one after the other. QSYPD adds the scheduler's queue time (from when a job became eligible to its start) to the run time of the completed jobs; RSYPD also counts failed jobs, so RSYPD ≤ QSYPD ≤ SYPD. Ensemble members need no setting.
- **Memory Bloat** uses the memory of the chunk's job, the components' restarts (one restart set each, not all the restarts of the run), and the executables as `path:processes`: `<component>.executable` for each component, `executables` for I/O servers. If an executable is a small launcher and the model code is in its own shared libraries (EC-Earth4's `oifs.exe` and `libarpifs.SP.so`), add those libraries to `executables` with the same number of processes.
- **Complexity** is the sum of the components' prognostic variables. If one is not given, it is estimated from its restart size, as in the Guide: restart bytes / (grid points × 8). This only works for gridded fields: for a component whose state is something else, such as LPJ-GUESS's patches and individuals, set `prognostic_variables`. An estimate above 1000 gives a warning.
- **Data Output Cost and Coupling Cost** are computed from the core-hours per simulated year you give. If you measured the coupling cost, for example with LUCIA in EC-Earth, give it as `coupling_cost = 0.26` or `26%` instead of `chsy_standalone`. Do the same for sequential coupling.
- **Workflow wrappers.** If one Slurm job runs several simulations, accounting cannot split it; `check` warns about this.

## Other schedulers

Export your accounting to a CSV file and set `accounting_csv = file.csv` in the `[machine ...]` section.

Columns: `job_id, state, submit, start, end, nodes, cores`. Optional: `job_name, eligible, gpus, energy_j, memory_bytes`. Times are `YYYY-MM-DDTHH:MM:SS`, `state` uses the Slurm names (`COMPLETED`, `FAILED`, ...), and `cores` are physical cores.

## References

- [Guidelines: metrics to quantify performance, energy and CO₂ footprint of CMIP7 simulations, v1.5](https://zenodo.org/records/21258398), which define every metric collected here.
- [CMIP7 Energy Consumption and Carbon Footprint Task Team](https://wcrp-cmip.org/cmip7-task-teams/energy-consumption/).
- [Acosta et al. (2024), The computational and energy cost of simulation and storage for climate science: lessons from CMIP6, GMD 17](https://gmd.copernicus.org/articles/17/3081/2024/gmd-17-3081-2024.html).

## Issues or doubts

Contact the CMIP7 Energy Consumption and Carbon Footprint Task Team: energy-carbon-questionnaire@wcrp-cmip.org

## License

MIT, see the `LICENSE` file.

## Maintainers

- Reported metrics: `METRICS` at the top of the script.
- Metric formulas: `evaluate_simulation()` and `build_row()`.
