import com.amazonaws.auth.AWSCredentials;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicSessionCredentials;
import com.amazonaws.regions.Regions;
import com.amazonaws.services.ec2.model.InstanceType;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClient;
import com.amazonaws.services.elasticmapreduce.model.HadoopJarStepConfig;
import com.amazonaws.services.elasticmapreduce.model.JobFlowInstancesConfig;
import com.amazonaws.services.elasticmapreduce.model.PlacementType;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowRequest;
import com.amazonaws.services.elasticmapreduce.model.RunJobFlowResult;
import com.amazonaws.services.elasticmapreduce.model.StepConfig;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.time.LocalDateTime;

public class Runner {
    static String bucket_name = "DIRT-bucket-2023";

    public static void main(String[] args) {
        System.out.println("HELLO WORLD ==> started at: " + LocalDateTime.now());
                final AmazonElasticMapReduce emr = AmazonElasticMapReduceClient.builder()
                .withRegion(Regions.US_EAST_1)
                .withCredentials(new AWSStaticCredentialsProvider(credentials))
                .build();


        HadoopJarStepConfig hadoopJarStep = new HadoopJarStepConfig()
                .withJar("s3://your-bucket/path-to-your-jar/your-application.jar") // Replace with your JAR location
                .withMainClass("com.example.YourMainClass") // Replace with your main class
                .withArgs("arg1", "arg2"); // Replace with your application arguments
        StepConfig stepConfig = new StepConfig()
                .withName("Your Step Name")
                .withHadoopJarStep(hadoopJarStep)
                .withActionOnFailure("TERMINATE_JOB_FLOW");
        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                .withInstanceCount(8)
                .withMasterInstanceType(InstanceType.M4Xlarge.toString())
                .withSlaveInstanceType(InstanceType.M4Xlarge.toString())
                .withHadoopVersion("2.7.2")
                                  .withKeepJobFlowAliveWhenNoSteps(false)
                .withPlacement(new PlacementType("us-east-1a")) ك
                        RunJobFlowRequest runFlowRequest = new RunJobFlowRequest()
                .withName("DIRT Implementation")
                .withInstances(instances)
                .withSteps(stepConfig)
                .withServiceRole("EMR_DefaultRole")
                .withJobFlowRole("EMR_EC2_DefaultRole")
                .withLogUri("s3n://"+bucket_name+"/logs/")
                .withReleaseLabel("emr-5.0.0"); 
    }

    RunJobFlowResult runJobFlowResult = emr.runJobFlow(runFlowRequest);
    String jobFlowId = runJobFlowResult.getJobFlowId();System.out.println("Ran job flow with id: "+jobFlowId);
}
