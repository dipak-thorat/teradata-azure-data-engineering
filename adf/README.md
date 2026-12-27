# ADF assets
The ARM template in ../deployment/ contains the real linked services, datasets,
pipeline(s), factory identity, and (retail) SHIR resource. PL_Main.json is a
readable extract with ARM parameter references; deploy via ARM, not as standalone JSON.
Trigger is manual by design. After a successful smoke test create a Schedule Trigger
in ADF Studio and set pipeline parameters. Set pipeline concurrency to 1 (included).
