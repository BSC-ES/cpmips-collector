# cpmips-collector

Collects the CMIP7 CPMIP metrics (User Guide v1.5) from Slurm accounting and fills the rows of the Task Team spreadsheet. One file, Python 3.6 or newer, nothing to install. It only reads: it does not submit jobs or change your files, and it uses the network only if you ask for `--ssh`.

## Use

Run it on a login node of the machine where the simulations ran, or from your laptop with `--ssh` (below).

```sh
python3 cpmip_collect.py init     # a few questions, creates cpmip.ini
python3 cpmip_collect.py check    # what can be collected and what is missing; writes nothing
python3 cpmip_collect.py run      # writes cpmip_results/
```

`run` lists three files to bring into the spreadsheet, in this order (the first two fill the Platform dropdown):

| File | Tab | Cell |
|---|---|---|
| `paste_modelling_group.tsv` | General Information | A11 |
| `paste_machines.tsv` | General Information | B17 |
| `paste_experiment_metrics.tsv` | Experiment Metrics | B8 |

Select the cell, then use *File > Import > Upload*, choose *Replace data at selected cell* and separator *Tab*. You can also open the file in a text editor and copy it from there. Do not copy from a terminal window, because terminals turn tabs into spaces and everything lands in one cell.

`per_simulation.csv` and `provenance.json` are for your records and stay with you.

To add another setup, such as another model, configuration or resolution, or more simulations, run `init` again. It adds to the existing `cpmip.ini` and keeps what is there; `init --force` starts a new file instead. The results always hold every setup, so paste them again over the rows you pasted before. Use one settings file per cluster. All options are in `example_cpmip.ini`.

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
| Centre | name, location, contact |
| Machine | location, physical cores per node, PUE, emission factor, idle power per node |
| Model | type, components, and the total number of grid points (or each component's grid and levels) |
| Simulation | machine, model, type, which jobs, simulated years, where the scientific output is |

Everything else comes from accounting. At the end `init` asks whether you want to report Tier 3: for each metric you type the value if you know it, or answer what the script needs to compute it. A metric that cannot be obtained stays blank, and `check` says why.

If you already know a value, give it directly (for example `coupling_cost = 0.12`, or `energy = 6615 MJ` with `energy_source = EAR`).

## Good to know

- **Experiment types.** In a `production` simulation, jobs that failed, timed out or were cancelled after starting go to the *Discarded* row, as in the Guide. Their simulated years are not known, so that row has no SYPD. A simulation declared `tuning` or `discarded` keeps all its jobs.
- **Energy.** The sheet asks for dynamic energy, which is the job's energy minus idle power × nodes × time. `idle_power_w` is the known idle power of a node, or what a job that does nothing consumes (Guide, Energy profiling). Total energy and the measurement method go in the comments column. Energy is read from the job steps that ran the model (`srun` or `mpirun`); the whole-job value is used only when no step has a reading.
- **Cores** are allocated physical cores: hyperthreads are not counted, and idle cores of a node you hold are. If nodes are shared between jobs on a machine with hyperthreading on, core-hours can be up to twice too high.
- **Data output** is measured when you run the script. If the output was already moved or deleted, write its size instead: `data_output = 7500 GB`.
- **Ensembles.** Jobs of one simulation must run one after the other. For members running at the same time, use `members = ...` and `{member}` in the job name.
- **Restart** must point to one restart set only, not to all the restarts of the run.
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

- Spreadsheet layout: `SHEET_COLUMNS`, `MACHINE_COLUMNS`, `GROUP_COLUMNS` at the top of the script.
- Metric formulas: `evaluate_simulation()` and `aggregate()`.
