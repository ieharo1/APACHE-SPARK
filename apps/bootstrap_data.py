#!/usr/bin/env python3
import argparse
import os
from pathlib import Path

import requests
import yaml


ROOT = Path("/opt/project")
CONFIG_PATH = ROOT / "configs" / "data_sources.yml"


def _download(url: str, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with output_path.open("wb") as target:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    target.write(chunk)


def _min_size_ok(path: Path, min_size_mb: int) -> bool:
    if not path.exists():
        return False
    return path.stat().st_size >= min_size_mb * 1024 * 1024


def _create_fallback_covid(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        f.write(
            "location,date,total_cases,new_cases,total_deaths,new_deaths,population\n"
        )
        for day in range(1, 366):
            f.write(f"FallbackLand,2025-01-{(day % 28) + 1:02d},{day*200},{day*3},{day*4},{day%5},10000000\n")


def _create_fallback_flights(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for i in range(1, 25001):
            f.write(f"XX,{1000+i},AAA,{100+i},BBB,{300+i},,0,CR2\n")


def run(dataset: str) -> None:
    with CONFIG_PATH.open("r", encoding="utf-8") as cfg_file:
        config = yaml.safe_load(cfg_file)

    datasets = config["datasets"]
    selected = datasets["all"] if dataset == "all" else [dataset]

    for ds in selected:
        ds_cfg = datasets[ds]
        output_path = ROOT / ds_cfg["output"]
        print(f"[BOOTSTRAP] Downloading {ds} -> {output_path}")
        try:
            _download(ds_cfg["url"], output_path)
        except Exception as ex:
            print(f"[BOOTSTRAP] Network failed for {ds}: {ex}")

        if not _min_size_ok(output_path, ds_cfg["min_size_mb"]):
            print(f"[BOOTSTRAP] Using fallback synthetic data for {ds}")
            if ds == "covid":
                _create_fallback_covid(output_path)
            elif ds == "flights":
                _create_fallback_flights(output_path)

        size_mb = round(output_path.stat().st_size / (1024 * 1024), 2)
        print(f"[BOOTSTRAP] Ready {ds}: {size_mb} MB")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--dataset",
        choices=["all", "covid", "flights"],
        default=os.getenv("DATASET", "all"),
    )
    args = parser.parse_args()
    run(args.dataset)
