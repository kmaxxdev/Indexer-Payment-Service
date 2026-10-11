# The hub's one Dragonfly: the stock image plus start.sh, which keeps the saved ACL file's `default` user in
# step with HUB_DRAGONFLY_PASSWORD (see start.sh). Build context = REPO ROOT.
FROM docker.dragonflydb.io/dragonflydb/dragonfly:v1.34.2
COPY --chmod=0755 stores/dragonfly/start.sh /usr/local/bin/hub-dragonfly-start.sh
ENTRYPOINT ["/usr/local/bin/hub-dragonfly-start.sh"]
