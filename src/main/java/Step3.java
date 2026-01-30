import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;


public class Step3 {

    // STEP3 MAPPER =>
    // INPUT => PATH , SLOT , W , |P , SLOT , W|, X_WORD , Y_WORD , |*, SLOTY , *| , |P , SLOT , *|
    // OUTPUT => KEY = *, SLOT , W        VALUE = P , SLOT , W , COUNT , X_WORD , Y_WORD , |*, SLOTY , *| , |P , SLOT , *|
    public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException { // p, slot, w, count, x, y, |*,slotY,*| |p,slot,*|
                                                           //
            String[] parts = value.toString().split("\t");
            Text out_key = new Text();
            Text out_value = new Text();
            String pkey = parts[0];
            String p_slot_kstar = parts[1];
            String[] key_split = pkey.split(",");

            out_key.set("*, " + key_split[1] + ", " + key_split[2]);// *, slot, w
            out_value.set(pkey + ", " + p_slot_kstar);// p, slot, w, count, x, y, |*,slotY,*|, |p,slot,*|

            context.write(out_key, out_value);// *, slot, w p, slot, w, count, x, y, |*,slotY,*|, |p,slot,*|
        }
    }

    // STEP3 REDUCER =>
    // INPUT => KEY = *, SLOT , W        VALUE = [ P , SLOT , W , COUNT , X_WORD , Y_WORD , |* , SLOTY , *| , |P , SLOT , *| , ...]
    // OUTPUT => KEY = P , SLOT , W , |P , SLOT ,  W| , X_WORD , Y_WORD , |* , SLOTY , *| , |P , SLOT , *|       VALUE = |* ,SLOT , W|
    public static class ReducerClass extends Reducer<Text, Text, Text, Text> {
       @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        long sum = 0;

        File tmp = File.createTempFile("step3-values-", ".txt");
        try (BufferedWriter bw = new BufferedWriter(new FileWriter(tmp))) {
            for (Text val : values) {
                String s = val.toString();
                bw.write(s);
                bw.newLine();

                // s format: p,slot,w,count,x,y,starSlotStar,pSlotStar
                long c = Long.parseLong(s.split(",")[3].trim());
                sum += c;
            }
        }

        try (BufferedReader br = new BufferedReader(new FileReader(tmp))) {
            String line;
            while ((line = br.readLine()) != null) {
                context.write(new Text(line), new Text(Long.toString(sum)));
            }
        } finally {
            if (!tmp.delete()) tmp.deleteOnExit();
        }
    }
    }

    public static class PartitionerClass extends Partitioner<Text, Text> {

        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            return Math.abs(((key.toString().split(",")[1].hashCode() % numPartitions)));
        }
    }

    public static class Combiner extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            // KEY => *, slot, w
            // VALUE=> p, slot, w, count, x, y, |*,slotY,*|, |p,slot,*|

            int count = 0;
            try {
                for (Text txt : values) {
                    count += Integer.parseInt(txt.toString());
                }
                context.write(key, new Text(String.valueOf(count)));
            } catch (Exception e) {
                e.printStackTrace();
                System.out.println(
                        "Error in Step3 Combiner --> key: " + key.toString() + " values: " + values.toString());
            }
        }
    }
}
