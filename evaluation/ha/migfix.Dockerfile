FROM alpine:3 AS migrations
COPY migrations /migrations
RUN sed -i -E "/^UPDATE application SET value = .* WHERE key = 'version';$/d" /migrations/*.sql

FROM calcard:eval
COPY --from=migrations --chown=1000:1000 /migrations /app/migrations
