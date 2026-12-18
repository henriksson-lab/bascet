date

  cargo run  --release  -p bascet-cli -- skesa \
    -i /husky/henriksson/atrandi/v8_wgs_mock5_pta/filtered_nohost.1.tirp.gz \
    -o /husky/henriksson/atrandi/v8_wgs_mock5_pta/new_skesa.1.zip \
    --skesa-workers 2 \
    --skesa-cores 10

date
