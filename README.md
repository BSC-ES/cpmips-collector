# cpmips-collector

A Python script that calculates the CPMIP metrics of your CMIP7 simulations. It reads Slurm's job records and the size of your output files, and asks you for the rest. The metrics are defined in the [Guidelines v1.5](https://zenodo.org/records/21258398).

It needs Python 3.6 or newer, and nothing else. It does not submit jobs or change your simulations.

## How to use it

On a login node of the machine where you ran the simulations:

```sh
git clone https://github.com/BSC-ES/cpmips-collector.git
cd cpmips-collector

python3 cpmip_collect.py init     # 1. answer some questions about your simulation
python3 cpmip_collect.py check    # 2. see the metrics
python3 cpmip_collect.py run      # 3. save them in cpmip_results/
```

Then copy the values into the Task Team spreadsheet.

- Your answers are saved in `cpmip.ini`, which you can edit. `cpmip_template.ini` shows all the options.
- To add another simulation, run `init` again.
- To work from your laptop, add `--ssh HOST` to each command.

## What you need to have at hand

| About | What |
|---|---|
| The machine | Physical cores per node; power of an idle node in watts\* |
| The model | Its components, such as atmosphere and ocean; for each one, its grid points, vertical levels and prognostic variables\* |
| One job that finished well | Its job ID, how many years it simulates, and where its output, restarts\* and executables\* are |
| All the jobs | Their job IDs, or a name pattern such as `a1b2_*_SIM` |
| For Tier 3\* | Core-hours per simulated year with I/O switched off, and with each component running alone |

\* Optional. Without it some metrics stay empty, and `check` says why.

## How it counts

- **Years and output:** those of the one job you describe, times the number of jobs that finished well. If your jobs simulate different lengths, give the average.
- **Core-hours:** physical cores only, not hyperthreads.
- **Energy:** what Slurm recorded for the whole job. If that value cannot be right, `check` says so and what it used instead.
- **Failed jobs:** they add core-hours and energy, but no simulated years.
- **QSYPD and RSYPD:** calculated as if the jobs ran one after another.

## Without Slurm

Put your job records in a CSV file, one line per job, and add `accounting_csv = file.csv` to the machine section of `cpmip.ini`.

- Columns: `job_id, state, submit, start, end, nodes, cores`
- Optional columns: `job_name, eligible, gpus, energy_j, memory_bytes`
- Times look like `2026-03-01T14:30:00`, and `state` is `COMPLETED` or `FAILED`.

## Help

Questions: energy-carbon-questionnaire@wcrp-cmip.org

Developed at the Barcelona Supercomputing Center for the [CMIP7 Energy Consumption and Carbon Footprint Task Team](https://wcrp-cmip.org/cmip7-task-teams/energy-consumption/). Background: [Acosta et al. 2024](https://gmd.copernicus.org/articles/17/3081/2024/gmd-17-3081-2024.html). License: MIT.
