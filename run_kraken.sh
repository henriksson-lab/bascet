cargo run -- --log-mode=log.txt kraken-raw \
-i=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/part_filtered.tirp.gz \
--out-raw=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/kraken_raw \
--out-matrix=/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/kraken_mat \
--temp=/home/mahogny/github/bascet/temp \
--db=/data/henlab/kraken/standard-8 \
-@=30

exit;

filtered.9.tirp.gz \



cargo run --profile=release -- --log-mode=log.txt kraken \
-i=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/test/part.tirp.gz \
--out-raw=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/test/kraken_raw \
--out-matrix=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/test/kraken_mat \
--temp=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/test/temp \
--db=/data/henlab/kraken/standard-8 \
-m=10GB -@=10

exit;




cargo run --profile=release -- --log-mode=log.txt kraken \
-i=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/filtered_nohost.1.tirp.gz \
--out-matrix=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/test/full1_kraken_mat \
--temp=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/test/temp \
--db=/data/henlab/kraken/standard-8 \
-m=10GB -@=10

