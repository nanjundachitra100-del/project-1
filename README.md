# Project 1

## Overview
This repository contains the initial project environment setup and data-processing library dependencies.

## Environment
- Python 3.14.5
- DuckDB 2.0.1
- Polars 2.2.0
- Pandera 0.37.1

## Project Setup

### 1. Clone the repository
```bash
git clone https://github.com/nanjundachitra100-del/project-1.git
cd project-1
```

### 2. Create a virtual environment
```bash
python -m venv .venv
```

### 3. Activate the environment

Windows PowerShell:
```powershell
.\.venv\Scripts\Activate.ps1
```

### 4. Install dependencies
```bash
python -m pip install -r requirements.txt
```

### 5. Verify Python
```bash
python --version
```

### 6. Verify libraries
```bash
python -c "import duckdb, polars, pandera.polars; print('All required libraries imported successfully!')"
```

## Week 1 Progress
- Git repository cloned and configured.
- Python virtual environment created.
- DuckDB installed and tested.
- Polars installed and tested.
- Pandera installed and tested.
- Dependencies documented in requirements.txt.