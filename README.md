# cpmips-collector

A Python script that calculates the CPMIP metrics of your CMIP7 simulations, as defined in the [Guidelines v1.5](https://zenodo.org/records/21258398). It uses Slurm's job records, the size of your files, and a few things you tell it.

It needs Python 3.6 or newer. It does not submit jobs or change your simulations.

## How to use it

On a login node of the machine where you ran the simulations:

```sh
git clone https://github.com/BSC-ES/cpmips-collector.git
cd cpmips-collector

python3 cpmip_collect.py init     # 1. answer some questions about your simulation
python3 cpmip_collect.py check    # 2. see the metrics
python3 cpmip_collect.py run      # 3. save them in cpmip_results/
```

To try it first, on any computer, use the invented simulation in `example.ini`:

```sh
python3 cpmip_collect.py check --config example.ini
```

You get this:

```text
  Tier 1
    Total Core-Hours                             19712.00
    Total Data Output [GB]                         100.00
    Dynamic Energy Consumption [MJ]                195.60
    Total Energy Consumption [MJ]                  354.00
  Tier 2
    SYPD                                             2.40
    QSYPD                                            2.13
    RSYPD                                            1.88
    Parallelisation                                   896
    Data Output Intensity [GB/core-hour]          0.00659
    Number of Grid Points                        16012058
  Tier 3
    Complexity                                         34
    Data Output Cost                                    -  optional: set chsy_no_io
    Coupling Cost                                    0.13
    Memory Bloat                                     9.49
```

Copy the values of your simulation into the Task Team spreadsheet. The rest of it (institute, machine, model) you fill in yourself.

- **To change an answer**, edit `cpmip.ini`. All the settings are explained in `cpmip_template.ini`.
- **To add another simulation**, run `init` again.
- **To work from your laptop**, add `--ssh HOST` to each command.

## What you need

| About | What |
|---|---|
| The machine | Physical cores per node, and watts used by an idle node\* |
| The model | Its components (atmosphere, ocean, ...) and, for each one, its grid points, vertical levels and prognostic variables\* |
| One job that finished well, called a *chunk* | Its job ID, the years it simulates, and where its output, restarts\* and executables\* are. If the files are gone, give their size, such as `50 GB` |
| All the jobs, also the failed ones | Their job IDs, or a name pattern such as `a1b2_*_SIM` |
| Tier 3\* | Core-hours per simulated year without I/O, and with each component running alone |

\* Optional. Without it some metrics stay empty, and `check` says why.

## How it counts

- **Simulated years and output:** those of the chunk, times the number of jobs that finished well. If your chunks differ in length, give the average.
- **Core-hours:** physical cores, not hyperthreads.
- **Energy:** what Slurm recorded for the whole job. If that value cannot be right, `check` says what it used instead.
- **Failed jobs:** they add core-hours and energy, but no simulated years.
- **QSYPD and RSYPD:** as if the jobs ran one after another.

## Without Slurm

List your jobs in a CSV file, and add `accounting_csv = file.csv` under `[machine ...]` in `cpmip.ini`:

```text
job_id,state,submit,start,end,nodes,cores
101,COMPLETED,2026-03-01T00:00:00,2026-03-01T01:00:00,2026-03-01T11:00:00,8,896
102,FAILED,2026-03-01T11:00:00,2026-03-01T12:00:00,2026-03-01T14:00:00,8,896
```

You can also add the columns `job_name`, `eligible`, `gpus`, `energy_j` and `memory_bytes`.

## Help

Questions: energy-carbon-questionnaire@wcrp-cmip.org

Developed at the Barcelona Supercomputing Center for the [CMIP7 Energy Consumption and Carbon Footprint Task Team](https://wcrp-cmip.org/cmip7-task-teams/energy-consumption/). Background: [Acosta et al. 2024](https://gmd.copernicus.org/articles/17/3081/2024/gmd-17-3081-2024.html). License: MIT.
