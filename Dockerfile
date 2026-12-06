FROM python:3.10
WORKDIR /app/finance-toolkit/
COPY . /app/finance-toolkit/
RUN pip install --upgrade setuptools pip
RUN python setup.py install

# Git commit (short hash and Unix timestamp) printed by `finance-toolkit --version`,
# provided by bin/docker-build.sh because the `.git` directory is not copied into
# the image (see .dockerignore).
ARG FTK_GIT_COMMIT
ARG FTK_GIT_COMMIT_TIME
ENV FTK_GIT_COMMIT=${FTK_GIT_COMMIT} FTK_GIT_COMMIT_TIME=${FTK_GIT_COMMIT_TIME}

VOLUME ["/data/source", "/data/target"]
ENV DOWNLOAD_DIR=/data/source
ENV FINANCE_ROOT=/data/target
ENV FTK_PYTHON_VERSION=3.10

ENTRYPOINT ["/app/finance-toolkit/entrypoint.sh"]
