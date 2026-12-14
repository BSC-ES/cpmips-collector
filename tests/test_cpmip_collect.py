"""End-to-end tests with a fake sacct/scontrol on PATH.  Run:  python3 -m unittest discover -s tests"""
import ast
import csv
import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SCRIPT = os.path.join(ROOT, "cpmip_collect.py")
sys.path.insert(0, ROOT)
import cpmip_collect as C  # noqa: E402

HEADER = C.SACCT_FIELDS
BASE_INI = """
[machine M1]
cores_per_node = 112
{machine_extra}

[simulation s1]
machine = M1
model = M
type = {type}
components = atm
atm.grid = 5242880
atm.levels = 90
chunk_job = {chunk}
years_per_chunk = {years}
atm.data_output = {data}
{model_extra}
jobs = {jobs}
{sim_extra}
"""


def time(hour, minute=0):
    return f"2026-03-01T{hour:02d}:{minute:02d}:00"


def alloc(job, state="COMPLETED", submit=0, eligible=0, start=0, end=1, nodes=2, cpus=224, energy="", name="exp_SIM",
          tres="billing=1", extra_elapsed=None, partition="gpp"):
    values = dict(JobID=job, JobName=name, State=state, Partition=partition, Submit=time(submit), Eligible=time(eligible),
                  Start=time(start), End=time(end), ElapsedRaw=str((end - start) * 3600 if extra_elapsed is None else extra_elapsed),
                  AllocCPUS=str(cpus), NNodes=str(nodes), NodeList="n[1-2]", NTasks="", AllocTRES=tres,
                  ConsumedEnergyRaw=str(energy), AveRSS="")
    return "|".join(values[k] for k in HEADER)


def step(job, name, tasks="", ave="", energy="", elapsed=3600, nodes=2, start=0, end=1, nodelist="n[1-2]", jobname=None):
    values = dict(JobID=f"{job}.{name}", JobName=jobname or name, State="COMPLETED", Partition="", Submit=time(0), Eligible=time(0),
                  Start=time(start), End=time(end), ElapsedRaw=str(elapsed), AllocCPUS="224", NNodes=str(nodes), NodeList=nodelist,
                  NTasks=str(tasks), AllocTRES="", ConsumedEnergyRaw=str(energy), AveRSS=ave)
    return "|".join(values[k] for k in HEADER)


class Case(unittest.TestCase):
    def run_tool(self, rows, ini=None, env=None, command="run", ssh=None, **fields):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        directory = self.tmp.name
        sacct = os.path.join(directory, "sacct.psv")
        with open(sacct, "w") as handle:
            handle.write("|".join(HEADER) + "\n" + "\n".join(rows) + "\n")
        values = dict(type="production", jobs="100", chunk="100", years="10", data="500 GB", machine_extra="", model_extra="",
                      sim_extra="")
        values.update(fields)
        path = os.path.join(directory, "cpmip.ini")
        with open(path, "w") as handle:
            handle.write((ini or BASE_INI).format(**values))
        full_env = dict(os.environ, PATH=os.path.join(HERE, "fake_bin") + os.pathsep + os.environ["PATH"], FAKE_SACCT_FILE=sacct)
        full_env.update(env or {})
        arguments = [sys.executable, SCRIPT, command, "--config", path]
        if ssh:                     # sacct and scontrol exist only behind the fake ssh
            self.ssh_log = os.path.join(directory, "ssh.log")
            full_env.update(PATH=os.path.join(HERE, "fake_ssh") + os.pathsep + os.environ["PATH"], FAKE_SSH_LOG=self.ssh_log)
            arguments += ["--ssh", ssh]
        self.output = os.path.join(directory, "out")
        if command == "run":
            arguments += ["--output", self.output]
        self.done = subprocess.run(arguments, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, env=full_env)
        return self.done

    def sheet(self):
        """{experiment type: {metric: text as reported}}, from per_setup.csv."""
        self.assertEqual(self.done.returncode, 0, self.done.stderr + self.done.stdout)
        with open(os.path.join(self.output, "per_setup.csv"), encoding="utf-8") as handle:
            return {row["experiment_type"]: row for row in csv.DictReader(handle)}

    def simulations(self):
        """Per simulation, from details.json."""
        with open(os.path.join(self.output, "details.json"), encoding="utf-8") as handle:
            return json.load(handle)["simulations"]


class Definitions(Case):
    def test_basic_metrics(self):
        # queued 1 h (Eligible 0 -> Start 1), ran 10 h. 112 cores on 1 node.
        rows = [alloc("100", start=1, end=11, nodes=1, cpus=112, energy=int(4e8))]
        row = self.run_tool(rows, machine_extra="idle_power_w = 100") and self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "1120.00")
        self.assertEqual(row["sypd"], "24.00")                  # 10 y in 10 h
        self.assertAlmostEqual(float(row["qsypd"]), 10 * 24 / 11.0, 2)
        self.assertAlmostEqual(float(row["rsypd"]), 10 * 24 / 11.0, 2)
        self.assertEqual(row["data_output_gb"], "500.00")
        self.assertAlmostEqual(float(row["data_output_intensity"]), 500 / 1120.0, 4)
        self.assertEqual(row["parallelisation"], "112")
        # dynamic = 400 MJ - 100 W x 1 node x 36000 s = 396.4 MJ
        self.assertEqual(row["energy_mj"], "396.40")
        self.assertIn("total energy (with idle): 400.00 MJ", row["comments"])
        self.assertIn("RAPL", row["comments"])
        self.assertIn("CHSY: 112.00 core-hours per simulated year", row["comments"])
        self.assertEqual(row["chsy"], "112.00")

    def test_precision_is_homogeneous(self):
        rows = [alloc("100", start=1, end=11, nodes=1, cpus=112, energy=int(4e8))]
        row = self.run_tool(rows, machine_extra="idle_power_w = 100",
                            sim_extra="chsy_no_io = 100\nchsy_standalone = 90") and self.sheet()["Production"]
        for key in ("core_hours", "data_output_gb", "energy_mj", "sypd", "qsypd", "rsypd", "data_output_cost", "coupling_cost"):
            self.assertRegex(row[key], r"^\d+\.\d\d$", key)
        self.assertRegex(row["data_output_intensity"], r"^\d+\.\d{5}$")
        simulation = self.simulations()[0]
        self.assertEqual((format(simulation["sypd"], ".2f"), format(simulation["coupling_cost"], ".2f")), (row["sypd"], "0.20"))
        self.assertEqual((simulation["simulated_years"], simulation["n_completed"]), (10.0, 1))

    def test_metrics_by_tier(self):
        self.assertEqual([key for key, _, tier, _ in C.METRICS if tier == 1], ["core_hours", "data_output_gb", "energy_mj", "energy_total_mj"])
        self.assertEqual([key for key, _, tier, _ in C.METRICS if tier == 2][-1], "grid_points")
        self.assertEqual([key for key, _, tier, _ in C.METRICS if tier == 3],
                         ["complexity", "data_output_cost", "coupling_cost", "memory_bloat"])

    def test_hyperthreads_not_counted(self):
        rows = [alloc("100", start=0, end=1, nodes=7, cpus=1568)]        # 224 logical CPUs on 112-core nodes
        row = self.run_tool(rows) and self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "784.00")
        self.assertEqual(row["parallelisation"], "784")

    def test_het_parts_are_capped_separately(self):
        rows = [alloc("100+0", end=1, nodes=1, cpus=224), alloc("100+1", end=1, nodes=1, cpus=56)]
        row = self.run_tool(rows) and self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "168.00")

    def test_cores_per_node_is_required(self):
        done = self.run_tool([alloc("100", end=1)], ini=BASE_INI.replace("cores_per_node = 112\n", ""))
        self.assertEqual(done.returncode, 2)
        self.assertIn("cores_per_node", done.stderr)

    def test_slurm_is_not_asked_about_nodes(self):
        with open(SCRIPT) as handle:
            self.assertNotIn('"show", "node"', handle.read())

    def test_queue_uses_eligible_not_submit(self):
        # Dependency chain: submitted at 0, eligible only at 5, started at 6.
        rows = [alloc("100", submit=0, eligible=5, start=6, end=8, nodes=1, cpus=112)]
        row = self.run_tool(rows, years="1") and self.sheet()["Production"]
        self.assertAlmostEqual(float(row["qsypd"]), 24 / 3.0, 2)

    def test_ratio_of_sums_across_jobs(self):
        rows = [alloc("100", start=0, end=1, nodes=1, cpus=112), alloc("101", eligible=1, start=1, end=4, nodes=1, cpus=112)]
        row = self.run_tool(rows, jobs="100,101", years="2") and self.sheet()["Production"]
        self.assertEqual(row["sypd"], "24.00")                  # 4 y / 4 h

    def test_failed_jobs_count_in_their_simulation(self):
        # Guide: Core-Hours are those consumed by the experiment, RSYPD includes workflow errors; Discarded is a
        # type of whole simulation, so a failed job of a production simulation stays in the Production row
        rows = [alloc("100", end=2, nodes=1, cpus=112, energy=int(2e8)),
                alloc("101", state="FAILED", eligible=2, start=2, end=3, nodes=1, cpus=112, energy=int(1e8)),
                alloc("102", eligible=3, start=3, end=5, nodes=1, cpus=112, energy=int(2e8))]
        self.run_tool(rows, jobs="100,101,102", years="2", machine_extra="idle_power_w = 0")
        sheet = self.sheet()
        self.assertEqual(list(sheet), ["Production"])
        self.assertEqual(sheet["Production"]["core_hours"], "560.00")    # 5 h x 112 cores, the failed hour included
        self.assertEqual(sheet["Production"]["energy_mj"], "500.00")
        self.assertEqual(sheet["Production"]["sypd"], "24.00")           # only completed: 4 y in 4 h
        self.assertEqual(sheet["Production"]["rsypd"], "19.20")          # span 5 h includes the failure
        self.assertEqual(sheet["Production"]["chsy"], "112.00")          # completed jobs only: 448 core-hours / 4 y
        self.assertIn("includes failed jobs: 1 (112.00 core-hours)", sheet["Production"]["comments"])

    def test_type_does_not_change_the_values(self):
        rows = [alloc("100", end=2, nodes=1, cpus=112), alloc("101", state="FAILED", start=2, end=3, nodes=1, cpus=112)]
        values = {}
        for kind in ("production", "tuning"):
            self.run_tool(rows, jobs="100,101", years="4", type=kind)
            row = self.sheet()[kind.capitalize()]
            values[kind] = (row["core_hours"], row["sypd"], row["rsypd"], row["chsy"])
        self.assertEqual(values["production"], values["tuning"])

    def test_discarded_simulation_explains_blanks(self):
        ini = BASE_INI.replace("years_per_chunk = {years}\n", "")
        rows = [alloc("100", state="TIMEOUT", end=2, nodes=1, cpus=112)]
        done = self.run_tool(rows, ini=ini, type="discarded", command="run")
        discarded = done.stdout.split("| Discarded |")[1].split("Results in")[0]
        for line in discarded.splitlines():
            if line.rstrip().endswith(" -"):
                self.fail("blank value without a reason: " + line)

    def test_failed_jobs_completed_in_slurm(self):
        # ScriptEngine (EC-Earth4) exits normally when the model crashed: Slurm says COMPLETED
        rows = [alloc("100", end=1, nodes=1, cpus=112), alloc("101", eligible=1, start=1, end=2, nodes=1, cpus=112),
                alloc("102", eligible=2, start=2, end=3, nodes=1, cpus=112)]
        self.run_tool(rows, jobs="100,101,102", chunk="102", years="1", sim_extra="failed_jobs = 100, 101, 999")
        sheet = self.sheet()
        self.assertEqual(list(sheet), ["Production"])
        self.assertEqual((sheet["Production"]["simulated_years"], sheet["Production"]["core_hours"]), ("1.00", "336.00"))
        self.assertEqual((sheet["Production"]["sypd"], sheet["Production"]["rsypd"]), ("24.00", "8.00"))
        self.assertIn("includes failed jobs: 2 (224.00 core-hours)", sheet["Production"]["comments"])
        self.assertIn("failed_jobs not among the jobs of the simulation: 999", sheet["Production"]["comments"])

    def test_chunk_cannot_be_a_failed_job(self):
        done = self.run_tool([alloc("100", end=1)], sim_extra="failed_jobs = 100")
        self.assertIn("chunk_job 100 is in failed_jobs", done.stderr)

    def test_years_as_a_fraction(self):
        row = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], years="1/12") and self.sheet()["Production"]
        self.assertEqual(row["sypd"], "2.00")                  # 1/12 year in 1 h
        self.assertIn("a number is expected", self.run_tool([alloc("100", end=1)], years="1/0").stderr)

    def test_tuning_keeps_failed_jobs(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112), alloc("101", state="FAILED", start=1, end=2, nodes=1, cpus=112)]
        self.run_tool(rows, jobs="100,101", type="tuning", years="1")
        sheet = self.sheet()
        self.assertEqual(list(sheet), ["Tuning"])
        self.assertEqual(sheet["Tuning"]["core_hours"], "224.00")
        self.assertEqual(sheet["Tuning"]["sypd"], "24.00")

    def test_declared_discarded_without_years(self):
        ini = BASE_INI.replace("simulated_years = {years}\n", "")
        self.run_tool([alloc("100", state="TIMEOUT", end=1, nodes=1, cpus=112)], ini=ini, type="discarded")
        self.assertEqual(self.sheet()["Discarded"]["core_hours"], "112.00")
        self.assertIsNone(self.simulations()[0]["simulated_years"])

    def test_cancelled_before_running_is_ignored(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112),
                alloc("101", state="CANCELLED by 1234", start=1, end=1, nodes=1, cpus=112)]
        self.run_tool(rows, jobs="100,101")
        self.assertEqual(list(self.sheet()), ["Production"])

    def test_running_jobs_are_not_counted(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112), alloc("101", state="RUNNING", start=1, end=2, nodes=1, cpus=112)]
        row = self.run_tool(rows, jobs="100,101") and self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "112.00")
        self.assertIn("still running", row["comments"])


class SlurmDetails(Case):
    def test_het_job_counts_elapsed_once(self):
        rows = [alloc("100+0", end=2, nodes=1, cpus=100), alloc("100+1", end=2, nodes=1, cpus=12)]
        row = self.run_tool(rows, years="2") and self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "224.00")
        self.assertEqual(row["sypd"], "24.00")
        self.assertEqual(row["parallelisation"], "112")

    def test_array_tasks_are_separate_jobs(self):
        rows = [alloc("100_1", end=1, nodes=1, cpus=112), alloc("100_2", start=1, end=2, nodes=1, cpus=112)]
        row = self.run_tool(rows, jobs="100_1,100_2", years="1", chunk="100_1") and self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "224.00")
        self.assertEqual(row["sypd"], "24.00")

    def test_array_parent_id_finds_its_tasks(self):
        rows = [alloc("100_1", end=1, nodes=1, cpus=112), alloc("100_2", start=1, end=2, nodes=1, cpus=112)]
        self.assertNotIn("not in the accounting", self.run_tool(rows, jobs="100", years="2").stdout)

    def test_no_energy_means_no_source_in_comments(self):
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], env={"FAKE_ENERGY_PLUGIN": "acct_gather_energy/none"})
        self.assertNotIn("energy source", self.sheet()["Production"]["comments"])

    def test_sampling_period_ignores_other_plugins(self):
        site = C.SlurmAccounting.__new__(C.SlurmAccounting)
        site.settings = {"JobAcctGatherFrequency": "energy=30,task=60"}
        self.assertEqual(site.min_step_s, 65)
        site.settings = {"JobAcctGatherFrequency": "45"}
        self.assertEqual(site.min_step_s, 50)

    def test_no_val_energy_is_missing(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112, energy="18446744073709551614")]
        self.run_tool(rows, machine_extra="idle_power_w = 100")
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "")
        self.assertIn("no energy in accounting", self.done.stdout)

    def test_energy_falls_back_to_the_whole_job(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112, energy=int(1e8)), step("100", "batch", energy=int(9e7), nodes=1),
                step("100", "extern", energy=int(1e8), nodes=1), step("100", "0", nodes=1)]
        self.run_tool(rows, machine_extra="idle_power_w = 0")
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "100.00")

    def test_sequential_model_steps_are_summed(self):
        rows = [alloc("100", end=2, nodes=1, cpus=112, energy=int(9e9)), step("100", "batch", energy=int(5e8), nodes=1),
                step("100", "0", energy=int(1e8), nodes=1, start=0, end=1), step("100", "1", energy=int(2e8), nodes=1, start=1, end=2)]
        self.run_tool(rows, machine_extra="idle_power_w = 0")
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "300.00")

    def test_implausible_whole_job_energy_uses_the_model_step(self):
        # srun: .0 runs on every node, the batch node included; the whole-job value is wrong (15.5 kW per node,
        # 16 x the model step), so the model step is used and a note says so
        rows = [alloc("100", end=1, nodes=7, cpus=784, energy=46737803, extra_elapsed=430),
                step("100", "batch", energy=349710, nodes=1, elapsed=430, nodelist="n1"),
                step("100", "extern", energy=46737803, nodes=7, elapsed=430, nodelist="n[1-7]"),
                step("100", "0", energy=2777235, nodes=7, elapsed=411, nodelist="n[1-7]")]
        out = self.run_tool(rows, machine_extra="idle_power_w = 0").stdout
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "2.78")
        self.assertIn("1 jobs have a whole-job energy reading above 1.25 times the power per node of their model "
                      "steps, which cannot be right: their model steps are used (job 100)", out)

    def test_one_node_job_is_compared_with_its_batch_step(self):
        # MN5 job 50108348 (ecRad, no srun): the whole job reads 1865 W, its batch step 855 W, so the batch step is used
        rows = [alloc("100", end=1, nodes=1, cpus=224, energy=983024, extra_elapsed=527),
                step("100", "batch", energy=450600, nodes=1, elapsed=527, nodelist="n1"),
                step("100", "extern", energy=983024, nodes=1, elapsed=527, nodelist="n1")]
        out = self.run_tool(rows, machine_extra="idle_power_w = 0").stdout
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "0.45")
        self.assertIn("cannot be right: their model steps are used (job 100)", out)

    def test_mpirun_energy_adds_the_batch_node(self):
        # Open MPI mpirun: orted (.0) runs on all nodes but the first, whose ranks run in the batch step.
        # The allocation value is wrong (2.8 kW per node), so the two steps are added.
        rows = [alloc("100", end=1, nodes=7, cpus=784, energy=7494378, extra_elapsed=385),
                step("100", "batch", energy=298860, nodes=1, elapsed=385, nodelist="n1"),
                step("100", "extern", energy=7494378, nodes=7, elapsed=385, nodelist="n[1-7]"),
                step("100", "0", energy=1887309, nodes=6, elapsed=369, nodelist="n[2-7]", jobname="orted")]
        self.run_tool(rows, machine_extra="idle_power_w = 100")
        # dynamic = 1887309 + 298860 J - 100 W x (6 nodes x 369 s + 1 node x 385 s)
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "1.93")
        self.assertIn("total energy (with idle): 2.19 MJ", self.sheet()["Production"]["comments"])

    def test_mpirun_whole_job_energy_when_plausible(self):
        # MN5 job 49358836 (EC-Earth3, Open MPI mpirun): the whole job reads 897 W per node, the model steps
        # (orted + batch) 861 W: plausible, so the whole job is used, like the core-hours
        rows = [alloc("100", end=1, nodes=2, cpus=448, energy=2320527, extra_elapsed=1293),
                step("100", "batch", energy=1105308, nodes=1, elapsed=1293, nodelist="n1"),
                step("100", "0", energy=14196, nodes=1, elapsed=40, nodelist="n1", jobname="bash"),
                step("100", "1", energy=1120877, nodes=1, elapsed=1293, nodelist="n2", jobname="orted")]
        out = self.run_tool(rows, machine_extra="idle_power_w = 350").stdout
        # 2320527 J - 350 W x 2 nodes x 1293 s
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "1.42")
        self.assertNotIn("cannot be right: their model steps are used", out)

    def test_broken_model_step_does_not_reject_the_whole_job(self):
        # MN5 job 49357700 (EC-Earth3, cancelled before the model started): the whole job reads 568 W per node,
        # but its orted step 767 J in 3116 s (0.25 W): the steps are broken, so the whole job is used
        rows = [alloc("100", end=1, nodes=2, cpus=448, energy=3124392, extra_elapsed=2750),
                step("100", "batch", energy=1491557, nodes=1, elapsed=2752, nodelist="n1"),
                step("100", "extern", energy=3124392, nodes=2, elapsed=2780, nodelist="n[1-2]"),
                step("100", "0", energy=14196, nodes=1, elapsed=1, nodelist="n1", jobname="bash"),
                step("100", "1", energy=14416, nodes=1, elapsed=42, nodelist="n2", jobname="bash"),
                step("100", "4", energy=767, nodes=1, elapsed=3116, nodelist="n2", jobname="orted")]
        out = self.run_tool(rows, machine_extra="idle_power_w = 350").stdout
        # 3124392 J - 350 W x 2 nodes x 2750 s
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "1.20")
        self.assertNotIn("cannot be right: their model steps are used", out)
        self.assertNotIn("draw less than idle_power_w", out)

    def test_whole_job_energy_counts_idle_allocated_nodes(self):
        # MN5 job 3513923: Intel MPI on 5 of 7 nodes; the 2 idle nodes were allocated too, so they count
        rows = [alloc("100", end=1, nodes=7, cpus=784, energy=290842, extra_elapsed=73),
                step("100", "batch", energy=45106, nodes=1, elapsed=73, nodelist="gs09r3b19"),
                step("100", "extern", energy=290842, nodes=7, elapsed=73, nodelist="gs09r3b[19,25-26,29,33,38,41]"),
                step("100", "0", energy=181133, nodes=5, elapsed=64, nodelist="gs09r3b[19,25-26,29,33]")]
        self.run_tool(rows, machine_extra="idle_power_w = 400")
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "0.09")      # 290842 J - 400 W x 7 nodes x 73 s

    def test_short_helper_step_without_reading_is_ignored(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112, energy=int(9e9)), step("100", "0", nodes=1, elapsed=3, start=0, end=0),
                step("100", "1", energy=int(1e8), nodes=1)]
        self.run_tool(rows, machine_extra="idle_power_w = 0")
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "100.00")

    def test_missing_idle_power_blanks_dynamic_energy(self):
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112, energy=int(1e8))])
        row = self.sheet()["Production"]
        self.assertEqual(row["energy_mj"], "")
        self.assertIn("total energy (with idle): 100.00 MJ", row["comments"])
        self.assertIn("idle_power_w", self.done.stdout)

    def test_no_energy_plugin_is_explained(self):
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], env={"FAKE_ENERGY_PLUGIN": "acct_gather_energy/none"})
        self.assertIn("no energy plugin", self.done.stdout)

    def test_short_job_without_energy_counts_zero(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112, energy=int(1e8)),
                alloc("101", start=1, end=2, nodes=1, cpus=112, extra_elapsed=30)]
        self.run_tool(rows, jobs="100,101", machine_extra="idle_power_w = 0")
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "100.00")

    def test_partial_node_energy_warns(self):
        rows = [alloc("100", end=1, nodes=1, cpus=50, energy=int(1e8))]
        self.assertIn("did not use whole nodes", self.run_tool(rows, machine_extra="idle_power_w = 0").stdout)

    def test_gpus_are_reported(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112, energy=int(1e8), tres="cpu=112,gres/gpu=4,gres/gpu:a100=4")]
        row = self.run_tool(rows, machine_extra="idle_power_w = 0") and self.sheet()["Production"]
        self.assertEqual(row["parallelisation"], "112 cores + 4 GPUs")
        self.assertIn("GPU energy is not included", row["comments"])

    def test_missing_job_id_is_reported(self):
        self.assertIn("not in the accounting", self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], jobs="100,999").stdout)

    def test_old_slurm_without_a_field(self):
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], env={"FAKE_SACCT_INVALID_FIELD": "AllocTRES"})
        self.assertEqual(self.sheet()["Production"]["core_hours"], "112.00")

    def test_rsypd_adds_the_failed_jobs(self):
        # waits 2 h, runs 1 h; the second chunk waits 1 h, runs 1 h; a failed retry runs 1 h
        rows = [alloc("100", start=2, end=3, nodes=1, cpus=112), alloc("101", submit=3, eligible=3, start=4, end=5, nodes=1, cpus=112),
                alloc("102", state="FAILED", submit=5, eligible=5, start=5, end=6, nodes=1, cpus=112)]
        self.run_tool(rows, jobs="100,101,102", years="1")
        row = self.sheet()["Production"]
        self.assertEqual((row["sypd"], row["qsypd"], row["rsypd"]), ("24.00", "9.60", "8.00"))     # 2 years in 2 h, 5 h, 6 h

    def test_job_name_glob(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112, name="a1_19_SIM"), alloc("101", start=1, end=2, nodes=1, cpus=112, name="a1_19_POST")]
        ini = BASE_INI.replace("jobs = {jobs}", "job_name = a1_*_SIM\nsince = 2026-01-01")
        row = self.run_tool(rows, ini=ini) and self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "112.00")

    def test_shared_job_between_simulations(self):
        extra = "\n[simulation s2]\nmachine = M1\nmodel = M\ntype = production\njobs = 100\nchunk_job = 100\nyears_per_chunk = 1\ncomponents = a\na.data_output = 1 GB\n"
        self.assertIn("another simulation", self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ini=BASE_INI + extra).stdout)


class Tier3(Case):
    def memory_rows(self):
        return [alloc("100", end=1, nodes=2, cpus=224), step("100", "batch", tasks=1, ave="1000000"),
                step("100", "extern", tasks=2, ave="1000"), step("100", "0", tasks=224, ave="1073741824")]

    def test_memory_bloat(self):
        model = "atm.restart = 100 GB\nexecutables = 100 MB:224"
        row = self.run_tool(self.memory_rows(), model_extra=model) and self.sheet()["Production"]
        expected = (224 * 2 ** 30 - 100e6 * 224) / 100e9
        self.assertAlmostEqual(float(row["memory_bloat"]), expected, 2)

    def test_mpirun_memory_adds_the_batch_node(self):
        # MN5 job 41461276: orted on 6 of 7 nodes; the batch step holds the ranks of the first node
        rows = [alloc("100", end=1, nodes=7, cpus=784, extra_elapsed=450),
                step("100", "batch", tasks=1, ave="33721591808", elapsed=450, nodes=1),
                step("100", "extern", tasks=7, ave="302957", elapsed=450, nodes=7),
                step("100", "0", tasks=6, ave="105385153024", elapsed=430, nodes=6)]
        row = self.run_tool(rows, model_extra="atm.restart = 100 GB\nexecutables = 1 GB:100") and self.sheet()["Production"]
        expected = (6 * 105385153024 + 33721591808 - 100e9) / 100e9
        self.assertAlmostEqual(float(row["memory_bloat"]), expected, 2)

    def test_single_node_mpirun_without_a_step(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112), step("100", "batch", tasks=1, ave="10737418240", nodes=1)]
        row = self.run_tool(rows, model_extra="atm.restart = 1 GB\nexecutables = 100 MB:10") and self.sheet()["Production"]
        self.assertAlmostEqual(float(row["memory_bloat"]), (10737418240 - 1e9) / 1e9, 2)

    def test_executables_separated_by_spaces(self):
        cfg_rows = [alloc("100", end=1, nodes=2, cpus=224), step("100", "0", tasks=224, ave="1073741824")]
        row = self.run_tool(cfg_rows, model_extra="atm.restart = 100 GB\nexecutables = 100 MB:200 50 MB:24") and self.sheet()["Production"]
        self.assertAlmostEqual(float(row["memory_bloat"]), (224 * 2 ** 30 - 100e6 * 200 - 50e6 * 24) / 100e9, 2)

    def test_executables_forms(self):
        self.assertEqual(C.parse_executables("/a/ifs.exe:595, /a/nemo.exe:187"), [("/a/ifs.exe", 595), ("/a/nemo.exe", 187)])
        self.assertEqual(C.parse_executables("/a/ifs.exe:595 /a/nemo.exe:187"), [("/a/ifs.exe", 595), ("/a/nemo.exe", 187)])
        self.assertEqual(C.parse_executables("100 MB:200 50 MB:24"), [("100 MB", 200), ("50 MB", 24)])
        self.assertIsNone(C.parse_executables("/a/ifs.exe"))
        self.assertIsNone(C.parse_executables("/a/ifs.exe:595 /a/nemo.exe"))
        self.assertEqual(C.parse_executables(""), [])

    def test_memory_units_are_base_1024(self):
        self.assertEqual(C.parse_memory("1024K"), 2 ** 20)
        self.assertEqual(C.parse_memory("1845227547"), 1845227547)

    def test_short_step_memory_is_rejected(self):
        rows = [alloc("100", end=1, nodes=2, cpus=224), step("100", "0", tasks=224, ave="100", elapsed=10)]
        model = "atm.restart = 100 GB\nexecutables = 100 MB:224"
        self.assertIn("shorter than Slurm", self.run_tool(rows, model_extra=model).stdout)

    def test_mpirun_memory_is_rejected(self):
        rows = [alloc("100", end=1, nodes=2, cpus=224), step("100", "batch", tasks=1, ave="100")]
        model = "atm.restart = 100 GB\nexecutables = 100 MB:224"
        self.assertIn("not started through Slurm", self.run_tool(rows, model_extra=model).stdout)

    def test_data_output_cost(self):
        row = self.run_tool([alloc("100", end=10, nodes=1, cpus=112)], sim_extra="chsy_no_io = 89.6") and self.sheet()["Production"]
        self.assertEqual(row["data_output_cost"], "0.20")                # 1 - 89.6 / 112

    def test_concurrent_coupling(self):
        row = self.run_tool([alloc("100", end=10, nodes=1, cpus=112)], sim_extra="chsy_standalone = 90") and self.sheet()["Production"]
        self.assertAlmostEqual(float(row["coupling_cost"]), 1 - 90 / 112.0, 2)

    def test_measured_coupling_cost(self):
        for given, expected in (("0.26", "0.26"), ("25.77%", "0.26"), ("8 %", "0.08")):
            row = self.run_tool([alloc("100", end=10, nodes=1, cpus=112)], sim_extra=f"coupling_cost = {given}") and \
                self.sheet()["Production"]
            self.assertEqual(row["coupling_cost"], expected)
            self.assertIn("coupling cost given by the centre", row["comments"])

    def test_coupling_cost_is_checked(self):
        done = self.run_tool([alloc("100", end=1)], sim_extra="coupling_cost = 25.77")
        self.assertIn("coupling_cost = 25.77: write a ratio such as 0.26, or a percentage such as 26%", done.stderr)
        done = self.run_tool([alloc("100", end=1)], sim_extra="coupling_cost = 0.2\nchsy_standalone = 90")
        self.assertIn("use only one of coupling_cost and chsy_standalone", done.stderr)

    def test_costs_are_explained_when_missing(self):
        out = self.run_tool([alloc("100", end=10, nodes=1, cpus=112)], command="check").stdout
        self.assertIn("optional: set chsy_no_io\n", out)
        self.assertIn("optional: set chsy_standalone or coupling_cost", out)
        self.assertIn("optional: set the components' prognostic_variables or restart", out)
        self.assertNotIn("s1: optional", out)     # one simulation in the row: no need to name it

    def test_reasons_name_the_simulation_when_a_row_has_several(self):
        second = BASE_INI.split("[simulation s1]")[1].replace("chunk_job = {chunk}", "chunk_job = 101").replace(
            "jobs = {jobs}", "jobs = 101")
        ini = BASE_INI + "\n[simulation s2]" + second
        out = self.run_tool([alloc("100", end=10, nodes=1, cpus=112), alloc("101", end=10, nodes=1, cpus=112)],
                            ini=ini, command="check").stdout
        self.assertIn("s1: optional: set chsy_no_io", out)

    def test_energy_from_another_source(self):
        extra = "energy = 6615 MJ\nenergy_source = EAR"
        row = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], sim_extra=extra) and self.sheet()["Production"]
        self.assertEqual(row["energy_mj"], "6615.00")
        self.assertIn("energy source: EAR", row["comments"])

    def test_parallel_members(self):
        # 2 members side by side, 2 chunks each (1 year per chunk): 4 years in 4 h of runs, no queue
        rows = [alloc("100", end=1, nodes=1, cpus=112), alloc("101", end=1, nodes=1, cpus=112),
                alloc("102", eligible=1, start=1, end=2, nodes=1, cpus=112), alloc("103", eligible=1, start=1, end=2, nodes=1, cpus=112)]
        out = self.run_tool(rows, jobs="100,101,102,103", years="1").stdout
        row = self.sheet()["Production"]
        self.assertEqual((row["sypd"], row["qsypd"], row["rsypd"], row["chsy"]), ("24.00", "24.00", "24.00", "112.00"))
        self.assertNotIn("WARNING", out)

    def test_queue_time_is_from_the_scheduler(self):
        # both submitted at 0 without a dependency: the second one queued 1 h
        rows = [alloc("100", end=1, nodes=1, cpus=112), alloc("101", start=1, end=2, nodes=1, cpus=112)]
        self.run_tool(rows, jobs="100,101", years="1")
        row = self.sheet()["Production"]
        self.assertEqual((row["sypd"], row["qsypd"], row["rsypd"]), ("24.00", "16.00", "16.00"))     # 2 years in 2 h, 3 h, 3 h

class Warnings(Case):
    def test_sound_values_give_no_warning(self):
        rows = [alloc("100", start=1, end=11, nodes=1, cpus=112, energy=int(1e7))]       # 278 W per node
        self.assertNotIn("WARNING", self.run_tool(rows, machine_extra="idle_power_w = 100").stdout)

    def test_energy_below_idle_blames_readings_or_idle_power(self):
        # LUMI job 23419540: 4 nodes, 161 W per node over the whole job, the batch node alone read 652 W
        rows = [alloc("100", end=2, nodes=4, cpus=1024, energy=2879748, extra_elapsed=4471),
                step("100", "batch", energy=2913930, nodes=1, elapsed=4471, nodelist="n1"),
                step("100", "0", energy=2879748, nodes=4, elapsed=4407, nodelist="n[1-4]")]
        out = self.run_tool(rows, machine_extra="idle_power_w = 280").stdout
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "")
        self.assertIn("WARNING: 1 jobs draw less than idle_power_w = 280 W per node (job 100: 161 W)", out)
        self.assertIn("Either idle_power_w is too high or the energy readings are incomplete", out)
        self.assertNotIn("is too high: dynamic energy", out)

    def test_one_job_below_idle_warns_even_if_the_total_is_positive(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112, energy=int(3.6e6)),            # 1000 W
                alloc("101", start=1, end=2, nodes=1, cpus=112, energy=int(3.6e5))]   # 100 W
        out = self.run_tool(rows, jobs="100,101", machine_extra="idle_power_w = 200").stdout
        self.assertEqual(self.sheet()["Production"]["energy_mj"], "2.52")
        self.assertIn("job 101: 100 W", out)
        self.assertNotIn("job 100:", out)

    def test_high_power_and_equal_speeds_give_no_warning(self):
        rows = [alloc("100", end=10, nodes=1, cpus=112, energy=int(1e11))]      # 2.8 MW per node: no upper limit
        out = self.run_tool(rows, machine_extra="idle_power_w = 100").stdout
        row = self.sheet()["Production"]
        self.assertEqual((row["sypd"], row["qsypd"], row["rsypd"]), ("24.00", "24.00", "24.00"))
        self.assertNotIn("WARNING", out)

    def test_computed_coupling_cost_below_zero(self):
        out = self.run_tool([alloc("100", end=10, nodes=1, cpus=112)], sim_extra="chsy_standalone = 640").stdout
        self.assertIn("Coupling Cost is -4.71", out)
        self.assertIn("check chsy_standalone", out)
        self.assertEqual(self.sheet()["Production"]["coupling_cost"], "-4.71")     # kept, so it can be checked

    def test_costs_above_one(self):
        out = self.run_tool([alloc("100", end=10, nodes=1, cpus=112)], sim_extra="chsy_standalone = -22.4\nchsy_no_io = -11.2").stdout
        self.assertIn("Coupling Cost is 1.20, but the Guide defines it as 1 minus a ratio of core-hours, so it is below 1: "
                      "check chsy_standalone", out)
        self.assertIn("Data Output Cost is 1.10", out)
        self.assertIn("2 WARNINGS above", out)

    def test_run_without_io_slower_than_the_run(self):
        out = self.run_tool([alloc("100", end=10, nodes=1, cpus=112)], sim_extra="chsy_no_io = 134.4").stdout
        self.assertIn("Data Output Cost is -0.20: it is negative only if the run without I/O cost more core-hours "
                      "than the run itself: check chsy_no_io", out)

    def test_negative_memory_bloat(self):
        rows = [alloc("100", end=1, nodes=2, cpus=224), step("100", "0", tasks=224, ave="1073741824")]
        out = self.run_tool(rows, model_extra="atm.restart = 100 GB\nexecutables = 2 GB:224").stdout
        self.assertIn("Memory Bloat is -2.07", out)

    def test_empty_output(self):
        self.assertIn("Data Output is 0 GB", self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], data="0 GB").stdout)

    def test_warnings_reach_details_without_paths(self):
        with tempfile.TemporaryDirectory() as empty:
            self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], data=empty, sim_extra="chsy_standalone = 224")
        with open(os.path.join(self.output, "details.json")) as handle:
            warnings = json.load(handle)["simulations"][0]["warnings"]
        self.assertEqual(len(warnings), 2)
        self.assertNotIn(empty, json.dumps(warnings))

class Inputs(Case):
    def test_scrub_keeps_words_and_hides_paths(self):
        self.assertEqual(C.scrub_path("the same run with I/O switched off, in GB/core-hour"),
                         "the same run with I/O switched off, in GB/core-hour")
        self.assertEqual(C.scrub_path("163 W/node, path not found: /home/bob/out, ~bob/x, $SCRATCH/y, run/1/out"),
                         "163 W/node, path not found: <path>, <path>, <path>, <path>")

    def test_executables_need_processes(self):
        done = self.run_tool([alloc("100", end=1)], model_extra="atm.restart = 100 GB\nexecutables = /x/ifs.exe")
        self.assertEqual(done.returncode, 2)
        self.assertIn("write path:processes", done.stderr)

    def test_unknown_sections_and_settings(self):
        ini = "[institute]\nname = A\n" + BASE_INI.replace("cores_per_node = 112", "cores_per_node = 112\npue = 1.2")
        done = self.run_tool([alloc("100", end=1)], ini=ini)
        self.assertIn("[institute]: unknown section; use machine or simulation", done.stderr)
        self.assertIn("unknown setting 'pue'", done.stderr)

    def test_chunk_inputs_count_for_every_completed_chunk(self):
        # 3 chunks of 2 years, each writing 10 GB of scientific output and 15 GB else; one failed retry adds no
        # years or output, but its core-hours count (Data Intensity is output / the experiment's core-hours)
        rows = [alloc("100", end=1, nodes=1, cpus=112), alloc("101", start=1, end=2, nodes=1, cpus=112),
                alloc("102", state="FAILED", start=2, end=3, nodes=1, cpus=112), alloc("103", start=3, end=4, nodes=1, cpus=112)]
        self.run_tool(rows, jobs="100,101,102,103", years="2", data="10 GB", sim_extra="all_output = 15 GB")
        row = self.sheet()["Production"]
        self.assertEqual((row["simulated_years"], row["data_output_gb"]), ("6.00", "30.00"))
        self.assertAlmostEqual(float(row["data_output_intensity"]), 75 / 448.0, 4)

    def test_chunk_paths_are_relative_to_the_run_directory(self):
        with tempfile.TemporaryDirectory() as rundir:
            os.makedirs(os.path.join(rundir, "output"))
            with open(os.path.join(rundir, "output", "a.nc"), "wb") as handle:
                handle.write(b"x" * 2000000)
            self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], data="output", sim_extra=f"rundir = {rundir}")
            with open(os.path.join(self.output, "details.json")) as handle:
                self.assertAlmostEqual(json.load(handle)["rows"][0]["data_output_gb"], 0.002, 6)      # 1 chunk

    def test_all_output_includes_the_scientific_output_once(self):
        with tempfile.TemporaryDirectory() as rundir:
            for name, size in (("output/a.nc", 6000000), ("restart/r.nc", 4000000)):
                os.makedirs(os.path.dirname(os.path.join(rundir, name)), exist_ok=True)
                with open(os.path.join(rundir, name), "wb") as handle:
                    handle.write(b"x" * size)
            for data, other in (("output", "restart"), ("output", "restart output"),   # output listed again or not
                                ("output/", "restart/ output/")):                     # folders written with a slash
                self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], data=data,
                              sim_extra=f"rundir = {rundir}\nall_output = {other}")
                self.assertAlmostEqual(float(self.sheet()["Production"]["data_output_intensity"]), 0.010 / 112, 5)

    def test_grids(self):
        self.assertEqual([C.horizontal_points(g) for g in ("88838", "362x292", "362 x 292", "20X20")], [88838, 105704, 105704, 400])
        for grid in ("TL255", "R2B8", "362x", "x292"):
            self.assertIsNone(C.horizontal_points(grid))

    def test_components_are_added_up(self):
        ini = BASE_INI.replace("components = atm", "components = atm, oce") + (
            "oce.grid = 362x292\noce.levels = 75\noce.prognostic_variables = 22\noce.data_output = 5 GB\noce.restart = 30 GB\n")
        rows = [alloc("100", end=1, nodes=2, cpus=224), step("100", "0", tasks=224, ave="1073741824")]
        atm_restart = 12 * 8 * 5242880 * 90                                # restart of 12 variables: complexity 12
        row = self.run_tool(rows, ini=ini, data="10 GB", model_extra=f"atm.restart = {atm_restart} B\nexecutables = 1 GB:224") \
            and self.sheet()["Production"]
        self.assertEqual(row["grid_points"], str(5242880 * 90 + 105704 * 75))
        self.assertEqual(row["complexity"], "34")                          # 12 (estimated) + 22
        self.assertEqual(row["data_output_gb"], "15.00")
        self.assertIn("complexity estimated from restart size", row["comments"])
        mo = atm_restart + 30e9
        self.assertAlmostEqual(float(row["memory_bloat"]), (224 * 2 ** 30 - 224e9) / mo, 2)
        self.assertAlmostEqual(float(row["data_output_intensity"]), (15e9 + mo) / 1e9 / 224, 4)

    def test_components_in_the_report(self):
        ini = BASE_INI.replace("components = atm", "components = atm, oce") + "oce.grid = 88838\noce.levels = 91\noce.data_output = 1 GB\n"
        rows = [alloc("100", end=1, nodes=2, cpus=224, energy=int(2e8)), step("100", "0", tasks=224, ave="1073741824", energy=int(2e8))]
        out = self.run_tool(rows, ini=ini, machine_extra="idle_power_w = 0",
                            model_extra="atm.prognostic_variables = 9\natm.executable = 1 GB:200\natm.restart = 10 GB\n"
                                        "oce.restart = 10 GB\nexecutables = 1 GB:24").stdout
        self.assertIn("  Per Component Metrics\n    atm\n      grid points: 5242880 = 5,242,880 points x 90 levels = 471,859,200\n"
                      "      complexity: 9\n      parallelisation: 200 processes\n", out)
        self.assertIn("    oce\n      grid points: 88838 = 88,838 points x 91 levels = 8,084,258\n"
                      "      complexity: 154.6 (estimated)\n      parallelisation: not known\n", out)
        self.assertIn("Dynamic Energy Consumption [MJ]", out)
        row = self.sheet()["Production"]
        self.assertEqual((row["energy_mj"], row["energy_total_mj"]), ("200.00", "200.00"))
        self.assertAlmostEqual(float(row["memory_bloat"]), (224 * 2 ** 30 - 224e9) / 20e9, 2)     # 200 + 24 executables

    def test_tiny_restart_estimate_warns(self):
        out = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], model_extra="atm.restart = 1 GB").stdout
        self.assertIn("WARNING: the complexity of atm estimated from its restart is 0.26, below one variable", out)

    def test_huge_restart_estimate_warns(self):
        # LPJ-GUESS (EC-Earth4): 13.5 GB of state on 26031 land cells is not gridded fields
        ini = BASE_INI.replace("atm.grid = 5242880\natm.levels = 90", "atm.grid = 26031\natm.levels = 1")
        out = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ini=ini, model_extra="atm.restart = 13.5 GB").stdout
        self.assertIn("WARNING: the complexity of atm estimated from its restart is 64827, more than 1000 variables", out)

    def test_missing_restart_is_explained(self):
        out = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], model_extra="atm.restart = /no/such/rst*",
                            command="check").stdout
        self.assertIn("atm.restart: path not found: /no/such/rst*", out)

    def test_one_executable_per_component(self):
        done = self.run_tool([alloc("100", end=1)], model_extra="atm.executable = a.exe:1 b.exe:2")
        self.assertIn("atm.executable: write one path:processes", done.stderr)

    def test_component_settings_are_checked(self):
        ini = BASE_INI + "lnd.grid = 10\natm.levels_x = 3\n"
        done = self.run_tool([alloc("100", end=1)], ini=ini.replace("atm.grid = 5242880", "atm.grid = TL639"))
        self.assertIn("lnd.grid: 'lnd' is not in components", done.stderr)
        self.assertIn("unknown setting 'atm.levels_x'", done.stderr)
        self.assertIn("atm.grid = TL639: write the number of horizontal points, or lon x lat", done.stderr)
        self.assertIn("unknown setting 'atm.levels_x' (did you mean atm.levels?)", done.stderr)

    def test_paths_separated_by_spaces_or_commas(self):
        with tempfile.TemporaryDirectory() as rundir:
            for name, size in (("srf001", 1000), ("srf002", 1000), ("a_restart_1.nc", 3000)):
                with open(os.path.join(rundir, name), "wb") as handle:
                    handle.write(b"x" * size)
            os.makedirs(os.path.join(rundir, "restart"))
            with open(os.path.join(rundir, "restart", "r.nc"), "wb") as handle:
                handle.write(b"x" * 5000)
            spec = C.in_rundir("srf0* a_*restart*.nc,restart", rundir)
            self.assertEqual(C.measure_paths(spec), (10000, ""))
        self.assertEqual(C.in_rundir("50 GB", "/run"), "50 GB")
        self.assertEqual(C.in_rundir("/abs/out out", "/run"), "/abs/out, /run/out")

    def test_chunk_size_and_memory_come_from_the_chunk(self):
        rows = [alloc("100", end=1, nodes=1, cpus=112), step("100", "0", tasks=112, ave="1073741824", nodes=1),
                alloc("101", start=1, end=2, nodes=2, cpus=224), step("101", "0", tasks=224, ave="3221225472")]
        out = self.run_tool(rows, jobs="100,101", chunk="101", model_extra="atm.restart = 100 GB\nexecutables = 1 GB:10").stdout
        row = self.sheet()["Production"]
        self.assertEqual(row["parallelisation"], "224")
        self.assertAlmostEqual(float(row["memory_bloat"]), (224 * 3221225472 - 10e9) / 100e9, 2)
        self.assertIn("job sizes vary", out)

    def test_chunk_job_must_exist_and_complete(self):
        out = self.run_tool([alloc("100", end=1, nodes=1, cpus=112), alloc("101", state="FAILED", start=1, end=2, nodes=1, cpus=112)],
                            jobs="100,101", chunk="101").stdout
        self.assertIn("chunk_job 101 did not complete normally", out)
        out = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], chunk="999").stdout
        self.assertIn("chunk_job 999 is not in the accounting (possibly purged): choose another job", out)
        self.assertNotIn("Parallelisation                                     -  \n", out)          # blank only with a reason

    def test_sheet_example_intensity(self):
        self.assertEqual(round(7500 / 181950.0, 3), 0.041)

    def test_typo_is_explained(self):
        done = self.run_tool([alloc("100", end=1)], sim_extra="years_per_chunks = 1")
        self.assertEqual(done.returncode, 2)
        self.assertIn("did you mean years_per_chunk", done.stderr)

    def test_all_problems_reported_at_once(self):
        done = self.run_tool([alloc("100", end=1)], type="wrong", jobs="abc")
        self.assertIn("production, tuning or discarded", done.stderr)
        self.assertIn("not a job ID", done.stderr)

    def test_folder_size_ignores_links_and_counts_hardlinks_once(self):
        with tempfile.TemporaryDirectory() as folder:
            with open(os.path.join(folder, "a"), "wb") as handle:
                handle.write(b"x" * 1000)
            os.link(os.path.join(folder, "a"), os.path.join(folder, "b"))
            with open(os.path.join(folder, "c"), "wb") as handle:
                handle.write(b"x" * 500)
            os.symlink("/usr/bin/env", os.path.join(folder, "link"))
            self.assertEqual(C.resolve_size(folder, {})[0], 1500)

    def test_missing_output_path_is_explained(self):
        done = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], data="/no/such/path")
        self.assertIn("path not found", done.stdout)

    def test_accented_names_under_c_locale(self):
        ini = BASE_INI.replace("[model M]", "[model Météo-ESM]").replace("model = M", "model = Météo-ESM")
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ini=ini, env={"LC_ALL": "C", "LANG": "C", "PYTHONUTF8": "0", "PYTHONCOERCECLOCALE": "0"})
        self.sheet()
        with open(os.path.join(self.output, "details.json"), encoding="utf-8") as handle:
            self.assertIn("Météo-ESM", json.load(handle)["rows"][0]["model"])

    def test_paths_stay_out_of_details(self):
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], data="/home/someuser/nothing")
        self.assertEqual(self.done.returncode, 0, self.done.stderr)
        with open(os.path.join(self.output, "details.json")) as handle:
            self.assertNotIn("someuser", handle.read())

    INIT_START = ["MN5", "112", ""]                             # machine, cores per node, idle power
    INIT_SIM = ["EC-Earth3", "production", "oifs, nemo",                   # model, type, components
                "88838", "91", "12", "362x292", "75", "",                   # per component: grid, levels, prognostic variables
                "41461276", "", "0.083333",                                # chunk job, run directory, years per chunk
                "out/ifs", "srf*", "ifs.exe:596", "out/nemo", "", "",      # per component: output, restart, executable
                "",                                                         # anything else
                "a1_*_SIM", "2026-01-01"]                                   # all jobs

    def run_init(self, answers, folder, *options):
        path = os.path.join(folder, "new.ini")
        env = dict(os.environ, PATH=os.path.join(HERE, "fake_bin") + os.pathsep + os.environ["PATH"])
        done = subprocess.run([sys.executable, SCRIPT, "init", "--config", path, *options], input="\n".join(answers) + "\n", stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, universal_newlines=True, env=env)
        self.assertEqual(done.returncode, 0, done.stderr + done.stdout)
        self.init_output = done.stdout
        return path, env

    def test_init_writes_a_valid_config(self):
        with tempfile.TemporaryDirectory() as folder:
            path, env = self.run_init(self.INIT_START + self.INIT_SIM + ["n"], folder)
            cfg = C.load_config(path)
            self.assertEqual(cfg["machines"]["MN5"]["cores_per_node"], 112)
            sim = cfg["simulations"][0]
            self.assertEqual((sim["model"], sim["chunk_job"], sim["years_per_chunk"], sim["job_name"]),
                             ("EC-Earth3", "41461276", 0.083333, "a1_*_SIM"))
            self.assertEqual(sim["components"]["oifs"], {"levels": 91, "prognostic_variables": 12, "data_output": "out/ifs",
                                                         "restart": "srf*", "horizontal_points": 88838, "grid": "88838",
                                                         "executable": ("ifs.exe", 596)})
            self.assertEqual((sim["components"]["nemo"]["prognostic_variables"], sim["components"]["nemo"]["restart"]), (None, ""))
            done = subprocess.run([sys.executable, SCRIPT, "init", "--config", path], input="", stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, universal_newlines=True, env=env)
            self.assertEqual(done.returncode, 2)                 # no answers: stops without touching the file
            self.assertEqual(len(C.load_config(path)["simulations"]), 1)
        self.assertIn("--- One chunk ---", self.init_output)
        self.assertIn("--- All jobs of the simulation ---", self.init_output)

    def first_setup(self, folder):
        path, _ = self.run_init(self.INIT_START + self.INIT_SIM + ["n"], folder)
        with open(path) as handle:
            return path, handle.read()

    def test_init_warns_about_a_file_check_rejects(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "new.ini")
            with open(path, "w") as handle:
                handle.write("[machine MN5]\ncores_per_node = 112\n\n[simulation old]\nmachine = MN5\nmodel = M\ntype = production\n"
                             "jobs = 1\nsimulated_years = 3\ndata_output = 1 GB\n")
            answers = ["", "M", "production", "atm", "5242880", "90", "", "200", "", "1", "1 GB", "", "", "", "2", "n"]
            self.run_init(answers, folder)
        self.assertIn("Note: check will not accept", self.init_output)
        self.assertIn("unknown setting 'simulated_years'", self.init_output)

    def test_init_adds_a_new_model_to_an_existing_file(self):
        with tempfile.TemporaryDirectory() as folder:
            path, before = self.first_setup(folder)
            answers = ["",                                               # machine: the one in the file
                       "EC-Earth3-HR", "production", "oifs", "6599680", "137", "",   # a new model
                       "200", "", "0.25", "50 GB", "", "", "", "a2_*_SIM", "2026-01-01", "n"]
            self.run_init(answers, folder)
            with open(path) as handle:
                self.assertTrue(handle.read().startswith(before))     # what was there is kept as it is
            cfg = C.load_config(path)
        self.assertIn("adds a new setup", self.init_output)
        self.assertEqual(list(cfg["machines"]), ["MN5"])
        self.assertEqual([(s["name"], s["model"]) for s in cfg["simulations"]], [("EC-Earth3", "EC-Earth3"), ("EC-Earth3-HR", "EC-Earth3-HR")])
        self.assertEqual(cfg["simulations"][1]["components"]["oifs"]["horizontal_points"], 6599680)

    def test_init_adds_a_new_machine_and_tier3(self):
        with tempfile.TemporaryDirectory() as folder:
            path, _ = self.first_setup(folder)
            answers = ["MN5-HBM", "112", "",                                       # a new machine
                       "EC-Earth3", "production", "oifs", "88838", "91", "",       # same model: named EC-Earth3-2
                       "300", "/run", "1", "out", "rst", "ifs.exe:595 nemo.exe:1", "ifs.exe:595", "", "a3_*_SIM", "2026-01-01",
                       "y", "2100", "", "2000",                                    # CHSY without I/O, no coupling cost, standalone CHSY
                       "xios.exe", "xios.exe:1"]                                   # I/O server executables (asked again)
            self.run_init(answers, folder)
            cfg = C.load_config(path)
        self.assertEqual(list(cfg["machines"]), ["MN5", "MN5-HBM"])
        sim = cfg["simulations"][1]
        self.assertEqual((sim["name"], sim["machine"], sim["chsy_no_io"], sim["chsy_standalone"]), ("EC-Earth3-2", "MN5-HBM", 2100.0, 2000.0))
        self.assertEqual((sim["components"]["oifs"]["data_output"], sim["components"]["oifs"]["restart"]), ("/run/out", "/run/rst"))
        self.assertEqual((sim["components"]["oifs"]["executable"], sim["executables"]), (("/run/ifs.exe", 595), [("/run/xios.exe", 1)]))

    def test_init_force_starts_a_new_file(self):
        with tempfile.TemporaryDirectory() as folder:
            path, _ = self.first_setup(folder)
            answers = self.INIT_START + ["X", "tuning", "atm", "5242880", "90", "", "7", "", "1", "1 GB", "", "", "",
                                         "b_*_SIM", "2026-01-01", "n"]
            self.run_init(answers, folder, "--force")
            cfg = C.load_config(path)
        self.assertEqual([s["name"] for s in cfg["simulations"]], ["X"])

    def test_double_quotes_cannot_break_a_paste(self):
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], sim_extra='energy = 1 MJ\nenergy_source = "EAR"')
        self.assertIn("energy source: 'EAR'", self.sheet()["Production"]["comments"])

    def test_tier3_prompts_explain_the_metrics(self):
        with tempfile.TemporaryDirectory() as folder:
            self.run_init(self.INIT_START + self.INIT_SIM + ["y", "", "", "", ""], folder)
        for text in ("I/O switched off", "standalone CHSY", "LUCIA", "Memory Bloat = (memory in use"):
            self.assertIn(text, self.init_output)

    def test_init_takes_a_measured_coupling_cost(self):
        with tempfile.TemporaryDirectory() as folder:
            answers = self.INIT_START + self.INIT_SIM[:11] + ["1/12"] + self.INIT_SIM[12:] + ["y", "", "25.77", "25.77%", ""]
            path, _ = self.run_init(answers, folder)          # 25.77 is refused, 25.77% accepted; no standalone CHSY asked
            sim = C.load_config(path)["simulations"][0]
        self.assertIn("Write a ratio such as 0.26", self.init_output)
        self.assertNotIn("Sum of the standalone CHSY", self.init_output)
        self.assertAlmostEqual(sim["coupling_cost"], 0.2577)
        self.assertAlmostEqual(sim["years_per_chunk"], 1 / 12.0)

    def test_check_writes_nothing(self):
        done = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], command="check")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, "cpmip_results")))
        self.assertIn("Nothing was saved", done.stdout)

    def test_report_and_records(self):
        with tempfile.TemporaryDirectory() as folder:
            self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], data=folder, years="1")
            row = self.sheet()["Production"]
        self.assertEqual(sorted(os.listdir(self.output)), ["details.json", "per_setup.csv"])
        with open(os.path.join(self.output, "details.json")) as handle:
            self.assertNotIn(folder, handle.read())
        self.assertEqual(self.simulations()[0]["name"], "s1")
        self.assertEqual((row["simulated_years"], row["core_hours"], row["chsy"]), ("1.00", "112.00", "112.00"))
        out = self.done.stdout
        for line in ("=== M1 | Production | M", "  Tier 1\n    Total Core-Hours", "  Tier 3\n    Complexity",
                     "  " + "=" * 60 + "\n\n  Other relevant information\n    CHSY ", "  General comments\n    "):
            self.assertIn(line, out)
        self.assertNotIn("column", out.lower())

    def test_csv_accounting(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "acct.csv")
            with open(path, "w") as handle:
                handle.write("job_id,state,submit,start,end,nodes,cores,energy_j\n")
                handle.write(f"100,COMPLETED,{time(0)},{time(1)},{time(3)},1,128,720000000\n")
            row = self.run_tool([], machine_extra=f"accounting_csv = {path}\nidle_power_w = 0", years="2") and self.sheet()["Production"]
            self.assertEqual(row["core_hours"], "256.00")
            self.assertAlmostEqual(float(row["energy_mj"]), 720.0, 2)
            self.assertAlmostEqual(float(row["qsypd"]), 16.0, 2)

    def test_example_gives_the_output_in_the_readme(self):
        done = subprocess.run([sys.executable, SCRIPT, "check", "--config", "example.ini"], cwd=ROOT,
                              stdout=subprocess.PIPE, universal_newlines=True)
        with open(os.path.join(ROOT, "README.md"), encoding="utf-8") as handle:
            readme = handle.read()
        report = done.stdout[done.stdout.index("  Tier 1"):done.stdout.index("  ===")]
        self.assertIn(report, readme)

    def test_template_config_is_valid(self):
        cfg = C.load_config(os.path.join(ROOT, "cpmip_template.ini"))
        self.assertEqual([s["job_name"] for s in cfg["simulations"]], ["a1b2_*_SIM"])

class OverSsh(Case):
    def log(self):
        with open(self.ssh_log) as handle:
            return handle.read()

    def test_accounting_runs_on_the_remote_host(self):
        rows = [alloc("100", end=10, nodes=1, cpus=224, energy=int(4e8))]
        self.run_tool(rows, ssh="mn5", machine_extra="idle_power_w = 100")
        row = self.sheet()["Production"]
        self.assertEqual(row["core_hours"], "1120.00")
        self.assertIn("RAPL", row["comments"])                   # scontrol reached too
        self.assertEqual(row["sypd"], "24.00")
        self.assertIn("mn5 bash -lc", self.log())
        self.assertIn("sacct", self.log())
        self.assertIn("-O exit", self.log())                     # shared connection is closed

    def test_without_ssh_sacct_is_not_on_the_laptop(self):
        # The guard of the test above: sacct must not be reachable outside the fake ssh.
        done = subprocess.run(["sh", "-c", "command -v sacct"], stdout=subprocess.PIPE, universal_newlines=True,
                              env=dict(os.environ, PATH=os.path.join(HERE, "fake_ssh") + os.pathsep + os.environ["PATH"]))
        self.assertEqual(done.stdout, "")

    def test_folder_is_measured_remotely_with_awkward_path(self):
        with tempfile.TemporaryDirectory() as folder:
            target = os.path.join(folder, "my_out'put")
            os.mkdir(target)
            with open(os.path.join(target, "a.nc"), "wb") as handle:
                handle.write(b"x" * 2000000)
            self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ssh="mn5", data=target)
            self.assertEqual(self.sheet()["Production"]["data_output_gb"], "0.00")
            self.assertIn("_remote_size", self.log())
            with open(os.path.join(self.output, "details.json")) as handle:     # keeps the unrounded values
                self.assertAlmostEqual(json.load(handle)["rows"][0]["data_output_gb"], 0.002, 6)

    def test_given_sizes_do_not_need_the_remote(self):
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ssh="mn5", data="7500 GB")
        self.assertEqual(self.sheet()["Production"]["data_output_gb"], "7500.00")
        self.assertNotIn("_remote_size", self.log())

    def test_connection_failure_is_explained(self):
        done = self.run_tool([alloc("100", end=1)], ssh="mn5", env={"FAKE_SSH_DOWN": "1"})
        self.assertEqual(done.returncode, 2)
        self.assertIn("mn5", done.stderr)
        self.assertIn("Connection refused", done.stderr)

    def test_no_python_on_remote_is_explained(self):
        done = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ssh="mn5", data="/some/folder",
                             env={"FAKE_SSH_FAIL_MATCH": "_remote_size"})
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("could not measure on mn5", done.stdout)
        self.assertEqual(self.sheet()["Production"]["data_output_gb"], "")

    def test_config_values_cannot_inject_shell_commands(self):
        marker = os.path.join(tempfile.gettempdir(), "cpmip_injected_%d" % os.getpid())
        ini = BASE_INI.replace("jobs = {jobs}", "job_name = exp_*\nsince = 2026-01-01\nusers = $(touch " + marker + ")")
        self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ini=ini, ssh="mn5")
        self.assertEqual(self.done.returncode, 0, self.done.stderr)
        self.assertFalse(os.path.exists(marker))

    def test_hint_keeps_the_ssh_option(self):
        done = self.run_tool([alloc("100", end=1, nodes=1, cpus=112)], ssh="mn5", command="check")
        self.assertRegex(done.stdout, r"run --config \S+cpmip\.ini --ssh mn5\n")


class Portability(unittest.TestCase):
    @unittest.skipIf(sys.version_info < (3, 8), "ast.parse has no feature_version before Python 3.8")
    def test_python36_syntax_and_stdlib_only(self):
        with open(SCRIPT) as handle:
            tree = ast.parse(handle.read(), feature_version=(3, 6))
        allowed = {"argparse", "collections", "configparser", "csv", "datetime", "difflib", "fnmatch", "glob", "io", "json", "os",
                   "re", "shlex", "shutil", "statistics", "subprocess", "sys", "tempfile"}
        used = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                used |= {n.name.split(".")[0] for n in node.names}
            elif isinstance(node, ast.ImportFrom):
                used.add(node.module.split(".")[0])
        self.assertLessEqual(used, allowed)


if __name__ == "__main__":
    unittest.main()
