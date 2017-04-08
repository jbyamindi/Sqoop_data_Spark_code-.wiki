Welcome to the Sqoop_data_Spark_code- wiki!

Sqoop Import Denormalized Table

sqoop import --driver com.amazon.redshift.jdbc42.Driver
-m 4 --target-dir sqoopFull</br> --as-parquetfile
--query 'SELECT d.*,p.manufacturer,p.department,p.brand,p.commodity_desc,p.sub_commodity_desc,p.curr_size_of_product,h.age_desc,h.marital_status_code,h.income_desc,h.homeowner_desc,h.hh_comp_desc,h.household_size_desc,h.kid_category_desc FROM transaction_data d 
JOIN product p on d.product_id = p.product_id 
LEFT JOIN hh_demographic h on d.household_key = h.household_key 
WHERE $CONDITIONS' 
--split-by d.household_key --map-column-java sales_value=Float
