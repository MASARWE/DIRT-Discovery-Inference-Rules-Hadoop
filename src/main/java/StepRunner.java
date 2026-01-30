import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

/**
 * Runs DIRT pipeline Steps 1..7.
 *
 * Expected args:
 *   StepRunner <Positive|Negative> NA NA <input1_or_prefix> [input2 ...]
 *
 * Notes:
 * - On EMR you cannot use shell vars like $INPUTS. You must pass inputs explicitly
 *   or pass a single S3 prefix (folder) like s3://bucket/biarcs/
 * - Passing a prefix (ending with "/") is supported: Hadoop will list the files under it.
 */
public class StepRunner {

    // Prefer s3:// (or s3a://) over s3n:// on modern EMR
    private static final String S3_SCHEME = "s3://";

    public static void main(String[] args) {
        System.out.println("StepRunner started.");
        System.out.println("ARGS = " + Arrays.toString(args));

        // We require at least 4 args: pos/neg + NA + NA + at least one input
        if (args == null || args.length < 4) {
            printUsageAndExit();
        }

        String posOrNeg = safe(args[0]);
        if (!posOrNeg.equalsIgnoreCase("Positive") && !posOrNeg.equalsIgnoreCase("Negative")) {
            System.err.println("Error: args[0] must be Positive or Negative, got: " + args[0]);
            printUsageAndExit();
        }

        // outputs
        String outputBase = S3_SCHEME + Runner.bucket_name + "/output/";
        Path out1 = new Path(outputBase + "DIRT_Step1_Output/");
        Path out2 = new Path(outputBase + "DIRT_Step2_Output/");
        Path out3 = new Path(outputBase + "DIRT_Step3_Output/");
        Path out4 = new Path(outputBase + "DIRT_Step4_Output/");
        Path out5 = new Path(outputBase + "DIRT_Step5_Output/");
        Path out6 = new Path(outputBase + "DIRT_Step6_Output/");
        Path out7 = new Path(outputBase + "DIRT_Step7_Output/");

        try {
            /* ---------- STEP 1 ---------- */
            Configuration conf1 = createBaseConfiguration();

            Path[] step1Inputs = parseInputPaths(args, 3);
            if (step1Inputs.length == 0) {
                System.err.println("Error: No input paths were parsed from args[3..].");
                printUsageAndExit();
            }

            System.out.println("Step1 inputs (" + step1Inputs.length + "):");
            for (Path p : step1Inputs) {
                System.out.println("  " + p);
            }

            Job job1 = createAndRunJob(
                    conf1,
                    "Step1",
                    Step1.class,
                    Step1.MapperClass.class,
                    Step1.ReducerClass.class,
                    Step1.PartitionerClass.class,
                    32,
                    step1Inputs,
                    out1
            );

            /* ---------- STEP 2 ---------- */
            Configuration conf2 = createBaseConfiguration();

            // carry NCounter values into conf2
            CounterGroup counters = job1.getCounters().getGroup("NCounter");
            for (Counter c : counters) {
                conf2.set(c.getName(), String.valueOf(c.getValue()));
            }

            createAndRunJob(
                    conf2,
                    "Step2",
                    Step2.class,
                    Step2.MapperClass.class,
                    Step2.ReducerClass.class,
                    Step2.PartitionerClass.class,
                    8,
                    new Path[]{ out1 },
                    out2
            );

            /* ---------- STEP 3 ---------- */
            createAndRunJob(
                    createBaseConfiguration(),
                    "Step3",
                    Step3.class,
                    Step3.MapperClass.class,
                    Step3.ReducerClass.class,
                    Step3.PartitionerClass.class,
                    8,
                    new Path[]{ out2 },
                    out3
            );

            /* ---------- STEP 4 ---------- */
            createAndRunJob(
                    createBaseConfiguration(),
                    "Step4",
                    Step4.class,
                    Step4.MapperClass.class,
                    Step4.ReducerClass.class,
                    Step4.PartitionerClass.class,
                    7,
                    new Path[]{ out3 },
                    out4
            );

            /* ---------- STEP 5 ---------- */
            createAndRunJob(
                    createBaseConfiguration(),
                    "Step5",
                    Step5.class,
                    Step5.MapperClass.class,
                    Step5.ReducerClass.class,
                    Step5.PartitionerClass.class,
                    5,
                    new Path[]{ out4 },
                    out5
            );

            /* ---------- STEP 6 ---------- */
            Path predsPath;
            if (posOrNeg.equalsIgnoreCase("Positive")) {
                predsPath = new Path(S3_SCHEME + Runner.bucket_name + "/positive-preds.txt");
            } else {
                predsPath = new Path(S3_SCHEME + Runner.bucket_name + "/negative-preds.txt");
            }

            System.out.println("Step6 inputs:");
            System.out.println("  " + out5);
            System.out.println("  " + predsPath);

            createAndRunJob(
                    createBaseConfiguration(),
                    "Step6",
                    Step6.class,
                    Step6.MapperClass.class,
                    Step6.ReducerClass.class,
                    Step6.PartitionerClass.class,
                    3,
                    new Path[]{ out5, predsPath },
                    out6
            );

            /* ---------- STEP 7 ---------- */
            createAndRunJob(
                    createBaseConfiguration(),
                    "Step7",
                    Step7.class,
                    Step7.MapperClass.class,
                    Step7.ReducerClass.class,
                    Step7.PartitionerClass.class,
                    1,
                    new Path[]{ out6 },
                    out7
            );

            System.out.println("All steps are done.");
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }

        System.out.println("StepRunner completed.");
    }

    private static void printUsageAndExit() {
        System.err.println("Usage:");
        System.err.println("  StepRunner <Positive|Negative> NA NA <input1> [input2 ...]");
        System.err.println("Example:");
        System.err.println("  StepRunner Positive NA NA s3://bucket/biarcs.00-of-99.gz ...");
        System.err.println("Or (recommended):");
        System.err.println("  StepRunner Positive NA NA s3://bucket/biarcs/");
        System.exit(2);
    }

    private static String safe(String s) {
        return s == null ? "" : s.trim();
    }

    /**
     * Parse input paths from args starting at startIdx.
     * - Skips null/empty/"NA"
     * - Accepts either:
     *    - many file paths, or
     *    - one prefix path ending with "/" (recommended)
     */
    private static Path[] parseInputPaths(String[] args, int startIdx) {
        List<Path> inputs = new ArrayList<>();
        for (int i = startIdx; i < args.length; i++) {
            String s = args[i];
            if (s == null) continue;
            s = s.trim();
            if (s.isEmpty()) continue;
            if (s.equalsIgnoreCase("NA")) continue;
            inputs.add(new Path(s));
        }
        return inputs.toArray(new Path[0]);
    }

    private static Configuration createBaseConfiguration() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.map.java.opts", "-Xmx5120m");
        conf.set("mapreduce.reduce.java.opts", "-Xmx8192m");
        conf.set("mapreduce.map.memory.mb", "6144");
        conf.set("mapreduce.reduce.memory.mb", "10240");
        return conf;
    }

    private static Job createAndRunJob(
            Configuration conf,
            String jobName,
            Class<?> jarClass,
            Class<? extends Mapper> mapper,
            Class<? extends Reducer> reducer,
            Class<? extends Partitioner> partitioner,
            int numReducers,
            Path[] inputPaths,
            Path outputPath) throws Exception {

        System.out.println("Configuring " + jobName);
        Job job = Job.getInstance(conf, jobName);

        job.setJarByClass(jarClass);
        job.setMapperClass(mapper);
        job.setReducerClass(reducer);

        if (partitioner != null) {
            job.setPartitionerClass(partitioner);
        }

        job.setNumReduceTasks(numReducers);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        if (inputPaths == null || inputPaths.length == 0) {
            throw new IllegalArgumentException(jobName + ": No input paths specified.");
        }

        // Add all inputs (files or prefix paths)
        for (Path p : inputPaths) {
            FileInputFormat.addInputPath(job, p);
        }

        // Delete existing output folder so reruns don't fail
        FileSystem fs = outputPath.getFileSystem(conf);
        if (fs.exists(outputPath)) {
            System.out.println("Deleting existing output: " + outputPath);
            fs.delete(outputPath, true);
        }

        FileOutputFormat.setOutputPath(job, outputPath);

        System.out.println("Launching " + jobName);
        if (!job.waitForCompletion(true)) {
            throw new RuntimeException(jobName + " failed: " + job.getStatus().getFailureInfo());
        }

        System.out.println(jobName + " finished");
        return job;
    }
}

