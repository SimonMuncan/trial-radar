# One image for all three Lambda functions. Each function selects its handler
# through image_config.command; the default below is the API.
FROM public.ecr.aws/lambda/python:3.12

COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /bin/uv

COPY pyproject.toml uv.lock ./
RUN uv export --frozen --no-dev --no-emit-project --no-hashes -o /tmp/requirements.txt \
 && uv pip install --no-cache --python /var/lang/bin/python3 \
      --target "${LAMBDA_TASK_ROOT}" -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

COPY src/trialradar "${LAMBDA_TASK_ROOT}/trialradar"

CMD ["trialradar.handlers.api.handler"]
