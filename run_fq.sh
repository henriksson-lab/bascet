cargo run -- --log-mode=log.txt to-fastq \
-i=/husky/henriksson/atrandi/v7_260116_mock_pta/filtered.1.tirp.gz \
--out-r1=/husky/henriksson/atrandi/v7_260116_mock_pta/asfq.1.R1.gz \
--out-r2=/husky/henriksson/atrandi/v7_260116_mock_pta/asfq.1.R2.gz \
--temp=/home/mahogny/github/bascet/temp \
-@=30

exit;

filtered.9.tirp.gz \

/husky/henriksson/atrandi/v6_251128_jyoti_mock_bulk/part_filtered.tirp.gz \




cargo run  --release  -p bascet-cli --  fastqc \
    -i /husky/henriksson/atrandi/v7_260116_mock_pta/filtered.1.tirp.gz \
    -o /husky/henriksson/atrandi/v7_260116_mock_pta/exp_fastqc.zip \
    --threads 16
