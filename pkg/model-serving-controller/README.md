## LLM serving workload lifecycle management

### Random Pod names in Hash mode

Enable the built-in plugin when creating a ModelServing. It applies to all
Entry and Worker Pods. The plugin list is immutable after creation.

```yaml
spec:
  replicaIdentity: Hash
  plugins:
    - name: pod-hash
      type: BuiltIn
```

The plugin reserves space for a five-character random suffix, shortening long
base names to fit a 63-character hostname. It runs before other Pod creation
hooks. Headless Services retain their Role-scoped names. Use the injected
`WORKER_INDEX` or the `modelserving.volcano.sh/rank` label for the member
number. A container restart or in-place image update preserves the physical
Pod. Recreating a Pod can change its name.

A leader retries an ambiguous create with the same name. After a leadership
change two names can temporarily exist for one rank. The controller compares
the owner UID, full instance IDs, rank, revision and Role template before
cleaning up duplicates. Among non-terminating copies it keeps the oldest,
breaking ties by UID. The affected ServingGroup remains unavailable until
cleanup completes. Check ModelServing conditions for `DuplicateHashMember`
and `InvalidHashIdentity`. Conflicting identities or histories require
investigation. A duplicate may consume resources and appear in DNS before
it disappears.

Before downgrading to a controller without this plugin, migrate or remove
ModelServings that use it.
