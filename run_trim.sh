
cargo run -- --log-mode=log.txt debarcode \
--r1=/husky/henriksson/atrandi/quicktrim_err/reads_S0_L008_R1_001.fastq.gz \
--r2=/husky/henriksson/atrandi/quicktrim_err/reads_S0_L008_R2_001.fastq.gz \
--out=/husky/henriksson/atrandi/quicktrim_err/trimmed.tirp \
atrandi-wgs





/husky/henriksson/atrandi/quicktrim_err


exit;

target/release/bascet --log-mode=log.txt debarcode \
--r1=/husky/henriksson/atrandi/rawdata/251128_scwgs_mock_sample2/newfiltered/mock2_S0_L008_R1_001.fastq.gz \
--r2=/husky/henriksson/atrandi/rawdata/251128_scwgs_mock_sample2/newfiltered/mock2_S0_L008_R2_001.fastq.gz \
--out=../quicktrim/benchmark/big_trimmed.tirp \
atrandi-wgs


exit;

target/release/bascet --log-mode=log.txt debarcode \
--r1=/husky/henriksson/atrandi/quicktrim_err/reads_S0_L008_R1_001.fastq.gz \
--r2=/husky/henriksson/atrandi/quicktrim_err/reads_S0_L008_R2_001.fastq.gz \
--out=/husky/henriksson/atrandi/quicktrim_err/trimmed.tirp \
atrandi-wgs


exit;

cargo run -- --log-mode=log.txt debarcode \
--r1=/husky/henriksson/atrandi/rawdata/251128_scwgs_mock_sample2/newfiltered/mock2_S0_L008_R1_001.fastq.gz \
--r2=/husky/henriksson/atrandi/rawdata/251128_scwgs_mock_sample2/newfiltered/mock2_S0_L008_R2_001.fastq.gz \
--out=../quicktrim/benchmark/big_trimmed.tirp \
atrandi-wgs



/husky/henriksson/atrandi/rawdata/251128_scwgs_mock_sample2/newfiltered/mock2_S0_L008_R1_001.fastq.gz 



exit;

--sizeof-stream-buffer=1gb \
--sizeof-compress-buffer=1gb \
--sizeof-compress-raw-buffer=1gb \
