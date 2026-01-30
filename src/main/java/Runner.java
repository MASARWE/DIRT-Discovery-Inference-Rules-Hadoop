
import java.time.LocalDateTime;

import com.amazonaws.auth.profile.ProfileCredentialsProvider;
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

public class Runner {
  static String bucket_name = "bucket-zaki-10-positive-last-test";

    public static void main(String[] args) {
        System.out.println("HELLO WORLD ==> started at: " + LocalDateTime.now());
                final AmazonElasticMapReduce emr = AmazonElasticMapReduceClient.builder()
                .withRegion(Regions.US_EAST_1)
                .withCredentials(new ProfileCredentialsProvider())
                .build();


        HadoopJarStepConfig hadoopJarStep = new HadoopJarStepConfig()
                .withJar("s3://"+bucket_name+"/my-aws-app-1.0-SNAPSHOT.jar") 
                .withMainClass("StepRunner") 
                .withArgs(args); 
        StepConfig stepConfig = new StepConfig()
                .withName("StepRunner")
                .withHadoopJarStep(hadoopJarStep)
                .withActionOnFailure("TERMINATE_JOB_FLOW");
        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                .withInstanceCount(8)
                .withMasterInstanceType(InstanceType.M4Xlarge.toString())
                .withSlaveInstanceType(InstanceType.M4Xlarge.toString())
                .withHadoopVersion("2.7.2")
                                  .withKeepJobFlowAliveWhenNoSteps(false)
                .withPlacement(new PlacementType("us-east-1a")) ;
                        RunJobFlowRequest runFlowRequest = new RunJobFlowRequest()
                .withName("DIRT Implementation")
                .withInstances(instances)
                .withSteps(stepConfig)
                .withServiceRole("EMR_DefaultRole")
                .withJobFlowRole("EMR_EC2_DefaultRole")
                .withLogUri("s3://"+bucket_name+"/logs/")
                .withReleaseLabel("emr-5.0.0"); 
    

    RunJobFlowResult runJobFlowResult = emr.runJobFlow(runFlowRequest);
    String jobFlowId = runJobFlowResult.getJobFlowId();
    System.out.println("start job flow with id: "+jobFlowId);        
    }
}

