# One image for every Lambda function (api, migrate, later ingest and summary).
# Each function selects its handler through image_config.command; the default
# below is the API.
# Base images pinned by digest (like .env for Compose), so the image ID only
# changes when our code or dependencies change. Update deliberately.
FROM public.ecr.aws/lambda/python:3.12@sha256:f87af9e03f13ef8dd0bfb29c4b24841029e59143db182e814172891718ef6516

COPY --from=ghcr.io/astral-sh/uv:0.11@sha256:77280f2f771df71f90786c314fe1bbc1e023feac652969bbf139c280babf2eb7 /uv /bin/uv

COPY pyproject.toml uv.lock ./
RUN uv export --frozen --no-dev --no-emit-project --no-hashes -o /tmp/requirements.txt \
 && uv pip install --no-cache --python /var/lang/bin/python3 \
      --target "${LAMBDA_TASK_ROOT}" -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

COPY src/trialradar "${LAMBDA_TASK_ROOT}/trialradar"

CMD ["trialradar.handlers.api.handler"]
