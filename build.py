import argparse
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent

JAVA_EXEC = None
JAVA_NAME = "java.exe" if os.name == "nt" else "java"
JAVAC_NAME = "javac.exe" if os.name == "nt" else "javac"

PROJECT_NAME = "pedidos-saga"

MAX_WORKERS = 2

APPLICATIONS = [
    "order-service",
    "orchestrator-service",
    "product-validation-service",
    "payment-service",
    "inventory-service"
]

ENV = os.environ.copy()

COMPOSE = [
    "docker", "compose",
    "--project-name", PROJECT_NAME,
    "--env-file", str(BASE_DIR / ".env"),
    "--file", str(BASE_DIR / "docker-compose.yml")
]


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Build and deploy Saga applications."
    )

    parser.add_argument(
        "applications",
        nargs="*",
        help="Applications to build. Default: all applications."
    )

    parser.add_argument(
        "--clean",
        action="store_true",
        help="Perform a clean Gradle build."
    )

    parser.add_argument(
        "--build-only",
        action="store_true",
        help="Build applications and images without starting containers."
    )

    parser.add_argument(
        "--java-home",
        type=Path,
        help="Explicit path to a JDK 17 installation."
    )

    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Validate JDK 17 and Compose configuration without building or starting containers."
    )

    args = parser.parse_args()

    for app in args.applications:
        if app not in APPLICATIONS:
            parser.error(
                f"Invalid application: {app}. "
                f"Available: {', '.join(APPLICATIONS)}"
            )

    args.applications = list(dict.fromkeys(args.applications))

    return args


def probe_jdk(java):
    """Resolve the actual JDK home and require Java and javac 17."""
    if not java.is_file():
        return None
    try:
        result = subprocess.run(
            [str(java), "-XshowSettings:properties", "-version"],
            capture_output=True, text=True, errors="replace", timeout=20,
            check=True
        )
        output = result.stdout + "\n" + result.stderr
        version = re.search(r"(?m)^\s*java\.specification\.version\s*=\s*(\S+)", output)
        home = re.search(r"(?m)^\s*java\.home\s*=\s*(.+)$", output)
        if not version or version.group(1) != "17" or not home:
            return None
        jdk = Path(home.group(1).strip()).resolve()
        if not (jdk / "bin" / JAVA_NAME).is_file():
            return None
        javac = jdk / "bin" / JAVAC_NAME
        if not javac.is_file():
            return None
        compiler = subprocess.run(
            [str(javac), "-version"], capture_output=True, text=True,
            errors="replace", timeout=20, check=True
        )
        if not re.search(r"\bjavac\s+17(?:[.\s+-]|$)", compiler.stdout + compiler.stderr):
            return None
        return jdk
    except (OSError, subprocess.SubprocessError):
        return None


def configure_java(explicit_home=None):
    global JAVA_EXEC
    candidates = []
    if explicit_home is not None:
        candidates.append(explicit_home.expanduser() / "bin" / JAVA_NAME)
    else:
        if os.environ.get("JAVA_HOME"):
            candidates.append(Path(os.environ["JAVA_HOME"]) / "bin" / JAVA_NAME)
        path_java = shutil.which(JAVA_NAME)
        if path_java:
            candidates.append(Path(path_java))
        if os.name == "nt" and os.environ.get("ProgramFiles"):
            candidates.append(Path(os.environ["ProgramFiles"]) / "Java" / "jdk-17" / "bin" / JAVA_NAME)

    for candidate in dict.fromkeys(candidates):
        jdk = probe_jdk(candidate)
        if jdk is not None:
            JAVA_EXEC = jdk / "bin" / JAVA_NAME
            ENV["JAVA_HOME"] = str(jdk)
            ENV["PATH"] = str(jdk / "bin") + os.pathsep + ENV.get("PATH", "")
            print(f"JDK 17: {jdk}", flush=True)
            return

    raise RuntimeError(
        "JDK 17 not found. Install a JDK 17 (including javac) and set "
        "JAVA_HOME or pass --java-home with its installation directory."
    )


def format_duration(seconds):
    minutes, seconds = divmod(int(seconds), 60)
    return f"{minutes}m {seconds:02d}s"


def run(command, directory=BASE_DIR):
    subprocess.run(
        command,
        cwd=directory,
        env=ENV,
        check=True
    )


def build_application(app, clean=False):
    start = time.perf_counter()

    app_dir = BASE_DIR / app

    wrapper = (
        app_dir / "gradle" / "wrapper" / "gradle-wrapper.jar"
    )

    if not wrapper.is_file():
        raise FileNotFoundError(
            f"Gradle Wrapper not found: {wrapper}"
        )

    print(f"\nBuilding {app}...", flush=True)

    command = [
        str(JAVA_EXEC),
        "-cp",
        str(wrapper),
        "org.gradle.wrapper.GradleWrapperMain",
        "--max-workers=" + str(MAX_WORKERS)
    ]

    if clean:
        command.append("clean")

    command.append("bootJar")

    run(command, app_dir)

    jars = list((app_dir / "build" / "libs").glob("*.jar"))

    if len(jars) != 1 or jars[0].name.endswith("-plain.jar"):
        raise RuntimeError(
            f"Invalid JAR output: {app}. "
            "Try running with --clean."
        )

    elapsed = time.perf_counter() - start

    print(
        f"Application {app} successfully built "
        f"in {format_duration(elapsed)}!",
        flush=True
    )

    return elapsed


def build_applications(applications, clean=False):
    results = {}

    for app in applications:
        results[app] = build_application(app, clean)

    return results


def build_docker_images(applications):
    print("\nBuilding Docker images...", flush=True)

    run(
        COMPOSE
        + ["--parallel", "1", "build"]
        + applications
    )


def docker_compose_up(applications, full_deploy):
    print("\nStarting Saga containers...", flush=True)

    command = COMPOSE + ["up", "-d", "--no-build"]

    if not full_deploy:
        command += ["--no-deps"] + applications

    run(command)

    run(COMPOSE + ["ps", "-a"])


def print_summary(results, total_time):
    print("\n" + "=" * 50, flush=True)
    print("PIPELINE SUMMARY", flush=True)
    print("=" * 50, flush=True)

    for app, elapsed in results.items():
        print(
            f"{app:<30} {format_duration(elapsed)}",
            flush=True
        )

    print("-" * 50, flush=True)

    print(
        f"Gradle builds: {format_duration(sum(results.values()))}",
        flush=True
    )

    print(
        f"Total pipeline: {format_duration(total_time)}",
        flush=True
    )

    print("=" * 50, flush=True)


def main():
    start = time.perf_counter()

    args = parse_arguments()

    full_deploy = not args.applications

    applications = args.applications or APPLICATIONS

    print("Pipeline started!", flush=True)

    print(
        f"Selected applications: {', '.join(applications)}",
        flush=True
    )

    print(
        f"Clean build: {args.clean}",
        flush=True
    )

    print(
        f"Build only: {args.build_only}",
        flush=True
    )

    configure_java(args.java_home)

    run([str(JAVA_EXEC), "-version"])

    if not (BASE_DIR / ".env").is_file():
        raise FileNotFoundError("Missing .env. Run scripts/configurar_local.py first.")

    run(COMPOSE + ["config", "--quiet"])

    if args.check_only:
        print("Preflight checks passed. No builds or containers started.", flush=True)
        return

    results = build_applications(
        applications,
        args.clean
    )

    build_docker_images(applications)

    if not args.build_only:
        docker_compose_up(
            applications,
            full_deploy
        )

    total_time = time.perf_counter() - start

    print_summary(results, total_time)

    print("\nPipeline finished successfully!", flush=True)


if __name__ == "__main__":
    try:
        main()

    except (subprocess.CalledProcessError, OSError, RuntimeError) as error:
        print(f"\nPipeline failed: {error}", file=sys.stderr)
        sys.exit(1)

    except KeyboardInterrupt:
        print("\nPipeline interrupted.", file=sys.stderr)
        sys.exit(130)
