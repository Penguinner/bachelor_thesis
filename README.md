# How to run

```
cd bachelor-thesis
docker build -t "thesis" .
docker run -d --name "bachelor-thesis" -v /extern:/extern -v /var/run/docker.sock:/var/run/docker.sock -v /proc/sys/vm/drop_caches:/drop_caches --network host "thesis"
```

5 min build time