package smartenergy.hbase;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

public class HBaseEnergyLoader {

    private static final TableName TABLE = TableName.valueOf("energie_stats");
    private static final byte[] CF_INFO = Bytes.toBytes("info");
    private static final byte[] CF_MESURES = Bytes.toBytes("mesures");

    public static void main(String[] args) throws IOException {
        Configuration config = HBaseConfiguration.create();

        try (Connection connection = ConnectionFactory.createConnection(config);
             Admin admin = connection.getAdmin()) {

            if (admin.tableExists(TABLE)) {
                admin.disableTable(TABLE);
                admin.deleteTable(TABLE);
            }

            TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(TABLE)
                    .setColumnFamily(ColumnFamilyDescriptorBuilder.of(CF_INFO))
                    .setColumnFamily(ColumnFamilyDescriptorBuilder.of(CF_MESURES))
                    .build();
            admin.createTable(descriptor);
            System.out.println("Table HBase 'energie_stats' creee.");

            try (Table table = connection.getTable(TABLE)) {
                insertRow(table, "reg_IDF", "Ile-de-France", "10257.0", "11517.0", "116.2", "83");
                insertRow(table, "reg_ARA", "Auvergne-Rhone-Alpes", "9601.9", "10318.0", "1980.4", "84");
                insertRow(table, "reg_HDF", "Hauts-de-France", "6325.6", "7096.0", "4108.4", "71");
                insertRow(table, "reg_GES", "Grand Est", "6226.1", "6911.0", "3437.8", "72");
                insertRow(table, "reg_NAQ", "Nouvelle-Aquitaine", "6098.1", "6761.0", "1240.7", "74");
                insertRow(table, "reg_OCC", "Occitanie", "5751.7", "6365.0", "2074.1", "65");
                insertRow(table, "reg_PAC", "Provence-Alpes-Cote d'Azur", "5026.5", "5647.0", "1035.1", "7");
                insertRow(table, "reg_PDL", "Pays de la Loire", "3827.7", "4315.0", "1199.0", "0");
                insertRow(table, "reg_NOR", "Normandie", "3384.5", "3730.0", "1479.5", "0");
                insertRow(table, "reg_BRE", "Bretagne", "2732.9", "3156.0", "1018.1", "0");
                insertRow(table, "reg_CVL", "Centre-Val de Loire", "2505.2", "2831.0", "1011.3", "0");
                insertRow(table, "reg_BFC", "Bourgogne-Franche-Comte", "2491.0", "2830.0", "678.2", "0");

                System.out.println("12 regions inserees dans HBase.");

                readRow(table, "reg_IDF");
                readRow(table, "reg_HDF");
            }
        }
    }

    private static void insertRow(Table table, String rowKey, String nom,
                                  String moy, String max, String ren, String pics) throws IOException {
        Put put = new Put(Bytes.toBytes(rowKey));
        put.addColumn(CF_INFO,    Bytes.toBytes("region"),     Bytes.toBytes(nom));
        put.addColumn(CF_MESURES, Bytes.toBytes("moy_mw"),     Bytes.toBytes(moy));
        put.addColumn(CF_MESURES, Bytes.toBytes("max_mw"),     Bytes.toBytes(max));
        put.addColumn(CF_MESURES, Bytes.toBytes("ren_moy_mw"), Bytes.toBytes(ren));
        put.addColumn(CF_MESURES, Bytes.toBytes("nb_pics"),    Bytes.toBytes(pics));
        table.put(put);
    }

    private static void readRow(Table table, String rowKey) throws IOException {
        Result r = table.get(new Get(Bytes.toBytes(rowKey)));
        String nom = Bytes.toString(r.getValue(CF_INFO, Bytes.toBytes("region")));
        String moy = Bytes.toString(r.getValue(CF_MESURES, Bytes.toBytes("moy_mw")));
        String ren = Bytes.toString(r.getValue(CF_MESURES, Bytes.toBytes("ren_moy_mw")));
        System.out.printf("Lecture HBase [%s] -> %s : %s MW (Renouvelable: %s MW)%n", rowKey, nom, moy, ren);
    }
}
