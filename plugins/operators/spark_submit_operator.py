"""Enhanced Spark submit operator with monitoring and resource configuration."""
from typing import Any

from airflow.models import BaseOperator
from airflow.exceptions import AirflowException


class EnhancedSparkSubmitOperator(BaseOperator):
    template_fields = ("application", "application_args", "spark_conf")
    ui_color = "#E87A00"

    def __init__(
        self,
        application: str,
        application_args: list[str] | None = None,
        master: str = "spark://spark-master:7077",
        deploy_mode: str = "cluster",
        driver_memory: str = "2g",
        executor_memory: str = "4g",
        executor_cores: int = 2,
        num_executors: int = 4,
        spark_conf: dict | None = None,
        jars: list[str] | None = None,
        packages: list[str] | None = None,
        timeout_seconds: int = 3600,
        poll_interval: int = 30,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.application = application
        self.application_args = application_args or []
        self.master = master
        self.deploy_mode = deploy_mode
        self.driver_memory = driver_memory
        self.executor_memory = executor_memory
        self.executor_cores = executor_cores
        self.num_executors = num_executors
        self.spark_conf = spark_conf or {}
        self.jars = jars or []
        self.packages = packages or []
        self.timeout_seconds = timeout_seconds
        self.poll_interval = poll_interval

    def execute(self, context: Any) -> dict:
        cmd = self._build_command()
        self.log.info("Submitting Spark application: %s", " ".join(cmd))

        import subprocess
        import time

        start_time = time.time()
        process = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )

        while process.poll() is None:
            elapsed = time.time() - start_time
            if elapsed > self.timeout_seconds:
                process.kill()
                raise AirflowException(
                    f"Spark job timed out after {self.timeout_seconds}s"
                )
            stdout_line = process.stdout.readline()
            if stdout_line:
                self.log.info(stdout_line.strip())
            time.sleep(1)

        returncode = process.returncode
        if returncode != 0:
            stderr = process.stderr.read()
            raise AirflowException(
                f"Spark job failed with exit code {returncode}: {stderr}"
            )

        elapsed = time.time() - start_time
        return {
            "application": self.application,
            "duration_seconds": round(elapsed, 1),
            "status": "success",
        }

    def _build_command(self) -> list[str]:
        cmd = [
            "spark-submit",
            "--master", self.master,
            "--deploy-mode", self.deploy_mode,
            "--driver-memory", self.driver_memory,
            "--executor-memory", self.executor_memory,
            "--executor-cores", str(self.executor_cores),
            "--num-executors", str(self.num_executors),
        ]

        for key, value in self.spark_conf.items():
            cmd.extend(["--conf", f"{key}={value}"])

        if self.jars:
            cmd.extend(["--jars", ",".join(self.jars)])

        if self.packages:
            cmd.extend(["--packages", ",".join(self.packages)])

        cmd.append(self.application)
        cmd.extend(self.application_args)

        return cmd
