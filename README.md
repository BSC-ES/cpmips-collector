# cpmips-collector

Measures the CMIP7 CPMIP metrics (Guidelines v1.5) that come from Slurm accounting and disk usage, and writes them ready to paste into the Task Team spreadsheet. One file, Python 3.6 or newer, nothing to install. It only reads: it does not submit jobs or change your files, and it uses the network only if you ask for `--ssh`.

Everything the script does not measure (institute, machine details and energy mix, model, experiment type, simulated years, resolution, complexity) you type in the spreadsheet directly.

## Use

Run it on a login node of the machine where the simulations ran, or from your laptop with `--ssh` (below).

```sh
python3 cpmip_collect.py init     # a few questions, creates cpmip.ini
python3 cpmip_collect.py check    # what can be measured and what is missing; writes nothing
python3 cpmip_collect.py run      # writes cpmip_results/
```

In the tab *Experiment Metrics* each setup (platform + experiment type + model) has its own row, where you type columns B to E, N and O. `run` writes the measured columns in two files with one line per setup, in the order it prints:

| File | Columns |
|---|---|
| `paste_columns_F_to_M.tsv` | Core-Hours, Data Output, Energy, SYPD, QSYPD, RSYPD, Parallelisation, Data Output Intensity |
| `paste_columns_P_to_S.tsv` | Data Output Cost, Coupling Cost, Memory Bloat, General Comments |

Paste each at its first column, in the first of those rows. Select the cell, then use *File > Import > Upload*, choose *Replace data at selected cell* and separator *Tab*. You can also open the file in a text editor and copy it from there. Do not copy from a terminal window, because terminals turn tabs into spaces and everything lands in one cell.

`per_simulation.csv` and `provenance.json` are for your records and stay with you.

To add another setup, such as another model, configuration or resolution, or more simulations, run `init` again. It adds to the existing `cpmip.ini` and keeps what is there; `init --force` starts a new file instead. The results always hold every setup. Use one settings file per cluster. All options are in `example_cpmip.ini`.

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
| Simulation | machine and model names, type, which jobs, simulated years, where the scientific output is |
| Tier 3 (optional) | core-hours per simulated year without I/O, and of the standalone components; one restart set and the executables with their processes |

The script measures the rest. A metric that cannot be obtained stays blank, and `check` says why.

## Good to know

- **Experiment types.** In a `production` simulation, jobs that failed, timed out or were cancelled after starting go to the *Discarded* row, as in the Guide. Their simulated years are not known, so that row has no SYPD. A simulation declared `tuning` or `discarded` keeps all its jobs.
- **Energy.** The sheet asks for dynamic energy, which is the job's energy minus idle power × nodes × time. `idle_power_w` is the known idle power of a node, or what a job that does nothing consumes (Guide, Energy profiling). Total energy and the measurement method go in the comments column. Energy is read from the job steps that ran the model (`srun` or `mpirun`); the whole-job value is used only when no step has a reading.
- **Cores** are allocated physical cores: hyperthreads are not counted, and idle cores of a node you hold are. If nodes are shared between jobs on a machine with hyperthreading on, core-hours can be up to twice too high.
- **Data output** is measured when you run the script. If the output was already moved or deleted, write its size instead: `data_output = 7500 GB`.
- **Ensembles.** Jobs of one simulation must run one after the other. For members running at the same time, use `members = ...` and `{member}` in the job name.
- **Memory Bloat** needs one restart set only, not all the restarts of the run, and `executables` as `path:processes`.
- **Data Output Cost and Coupling Cost** are computed from the core-hours per simulated year you give. For sequential coupling, type the Coupling Cost in the spreadsheet.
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

MIT, see [LICENSE](LICENSE).

## Maintainers

- Spreadsheet columns: `PASTE_BLOCKS` at the top of the script.
- Metric formulas: `evaluate_simulation()` and `build_row()`.
