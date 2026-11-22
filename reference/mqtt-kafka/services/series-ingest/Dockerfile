# series ingest for the MQTT and Kafka pipeline. Build from the repository root:
#   docker build -f reference/mqtt-kafka/services/series-ingest/Dockerfile -t hopwake-mqtt-kafka-series-ingest-py .
# PROTOS names the .proto directory compiled into the image's descriptor set.
ARG SVC=reference/mqtt-kafka/services/series-ingest
ARG PROTOS=reference/mqtt-kafka/protos

FROM python:3.12-slim AS protos
ARG SVC
ARG PROTOS
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONDONTWRITEBYTECODE=1
RUN pip install grpcio-tools==1.78.0 protobuf==6.33.6
WORKDIR /build
COPY ${SVC}/build_descriptors.py ./
COPY ${SVC}/series_ingest ./series_ingest
COPY ${PROTOS} ./protos
RUN python build_descriptors.py protos protos.desc protos.json

FROM python:3.12-slim AS app
ARG SVC
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /src
COPY ${SVC}/requirements.txt ./
COPY pkg/hook/python ./pkg/hook/python
RUN pip install -r requirements.txt ./pkg/hook/python && rm -rf /src
WORKDIR /app
COPY --from=protos /build/protos.desc /build/protos.json ./
COPY ${SVC}/series_ingest ./series_ingest

FROM app AS test
ARG SVC
COPY ${SVC}/tests ./tests
RUN python -m unittest discover -s tests -v && touch /tests-passed

FROM app
# Only built once the tests have passed.
COPY --from=test /tests-passed /tmp/tests-passed
USER nobody
ENTRYPOINT ["python", "-m", "series_ingest"]
