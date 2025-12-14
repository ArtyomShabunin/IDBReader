from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

setup(
    name="idb-reader",
    version="0.1.0",
    author="",
    description="Библиотека для чтения IDB архивов SPPA-3000T и backup баз данных InfluxDB",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/yourusername/idb-reader",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "Topic :: Software Development :: Libraries :: Python Modules",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.8",
    install_requires=[
        "pandas>=1.3.0",
    ],
    extras_require={
        "influxdb": [
            "influxio>=0.1.0",  # Для чтения TSM файлов InfluxDB
        ],
    },
)
