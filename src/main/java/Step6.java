import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;

public class Step6 {
    private static final boolean DEBUG = false;

    private static String normalizePath(String path) {
        if (path == null) return "";
        return path.trim().replaceAll("\\s+", " ");
    }

    public static String iterable_to_str(Iterable<Text> values) {
        String str = "";
        for (Text val : values)
            str = str + val + "#";
        return str;
    }

    public static String iterable_to_string(Iterable<Text> values) {
        List<Text> copy = new ArrayList<>();
        for (Text val : values) {
            copy.add(new Text(val)); // make a safe copy of each Text
        }

        String str = "";
        for (Text val : copy)
            str += val.toString() + "#";
        return str;
    }

    public static String fix_path(String path) {
        String p = normalizePath(path);
        // If the test-set gives reversed form: "Y ... X", normalize to "X ... Y"
        if (p.startsWith("Y ") && p.endsWith(" X")) {
            String inner = p.substring(2, p.length() - 2).trim();
            return "X " + inner + " Y";
        }
        return p;
    }


    //---------------> STEP6 MAPPER =>
    // INPUT => PATH \T word,slot,mi#word,slot,mi#word,slot,mi  (FROM STEP5)
    //OUTPUT => KEY = PATH        VALUE = word,slot,mi#word,slot,mi#word,slot,mi


    //  INPUT => PATH_0 \T PATH_1  (TEST INPUT POS/NEG PAIRS)
    //OUTPUT => KEY = PATH        VALUE = 0@otherPath  
//              KEY = otherPath   VALUE = 1@path 

    public static class MapperClass extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // 0:path \t 1:"word,slot,mi#word,slot,mi#word,slot,mi"
            try {
                String val_String = value.toString();
                if (DEBUG) System.err.println("DEBUG: Step6 Mapper input value: " + val_String);
if (val_String.contains(",")) { // if is the step 5 output (there mi )
                    String[] parts = val_String.split("\t");
                    String path = parts[0];
                    String wordInfos = parts[1]; // word , slot , mi # word , slot , mi...#wordn , slot*n , mi*n

                    if (DEBUG) System.err.println("DEBUG: Step6 Mapper emitting path: " + path + ", wordInfos: " + wordInfos);
context.write(new Text(path), new Text(wordInfos));
                    // KEY=> path
                    // VALUE => word,slot,mi#word,slot,mi#word,slot,mi
                } else {

                    // WE ARE IN CASE OF TEST (POS / NEG) INPUT -- NO mi
                    // VALUE => PATH_0 \T PATH_1

                    String[] paths = val_String.split("\t");
                    if (DEBUG) System.err.println("DEBUG: Step6 Mapper split paths: " + paths[0] + ", " + paths[1]);
String path0 = fix_path(paths[0]);
                    String path1 = fix_path(paths[1]);
                    // X release into Y, X secrete into Y
                    if (DEBUG) System.err.println("DEBUG: Step6 Mapper emitting paths: " + path0 + ", " + path1);
context.write(new Text(path0), new Text("0@" + path1));
                    context.write(new Text(path1), new Text("1@" + path0));

                    // X release into Y\t 0@X secrete into Y
                    // X secrete into Y\t 1@X release into Y

                }

            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    public static class ReducerClass extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            // key => path
            // values => ["word , x\y , mi # word , x\y , mi # "0@otherPath ]
            try {
                String string_value = iterable_to_str(values);
                System.err
                        .println("DEBUG: Step6 Reducer input key: " + key.toString() + ", values:"
                                + string_value);

                // key => path
                // values => word,slot,mi#0@otherPath#word,slot,mi#word,slot,mi#0@otherPath#
                context.write(key, new Text(string_value));
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    public static class PartitionerClass extends Partitioner<Text, Text> {

        @Override
        public int getPartition(Text key, Text value, int numPartitions) {
            return Math.abs(((key.toString().hashCode()) % numPartitions));
        }
    }

}
