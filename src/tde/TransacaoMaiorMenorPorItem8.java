package tde;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;
import org.apache.log4j.BasicConfigurator;
import tde.Writables.MinMaxWritable;

import java.io.IOException;

public class TransacaoMaiorMenorPorItem8 {

    public static void main(String[] args) throws Exception {
        BasicConfigurator.configure();

        Configuration c = new Configuration();
        String[] files = new GenericOptionsParser(c, args).getRemainingArgs();

        Path input = new Path(files[0]);
        Path output = new Path(files[1]);
        FileSystem fs = FileSystem.get(c);

        if (fs.exists(output)) {
            fs.delete(output, true);
        }

        Job job = Job.getInstance(c, "TransacaoMaiorMenorPorItem");
        job.setJarByClass(TransacaoMaiorMenorPorItem8.class);
        job.setMapperClass(MapTransacaoMaiorMenorItem.class);
        job.setCombinerClass(CombinerTransacaoMaiorMenorItem.class);
        job.setReducerClass(ReducerTransacaoMaiorMenorItem.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(MinMaxWritable.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(MinMaxWritable.class);

        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }

    public static class MapTransacaoMaiorMenorItem extends Mapper<LongWritable, Text, Text, MinMaxWritable> {
        public void map(LongWritable key, Text value, Context con) throws IOException, InterruptedException {
            if (key.get() == 0) return;

            String[] tabela = value.toString().split(";");
            String pais = tabela[0];
            String ano = tabela[1];
            String tipoTransacao = tabela[7];
            if (!tipoTransacao.equals("No Quantity")) {
                try {
                    float valor = Float.parseFloat(tabela[5]);
                    float quantidade = Float.parseFloat(tabela[8]);
                    float valorPorItem = quantidade != 0 ? valor / quantidade : 0;

                    con.write(new Text(pais + "-" + ano), new MinMaxWritable(valorPorItem, valorPorItem));
                } catch (NumberFormatException e) {
                    System.err.println("Invalid number format: " + e.getMessage());
                }
            }
        }
    }

    public static class CombinerTransacaoMaiorMenorItem extends Reducer<Text, MinMaxWritable, Text, MinMaxWritable> {
        public void reduce(Text key, Iterable<MinMaxWritable> values, Context con) throws IOException, InterruptedException {
            float min = Float.MAX_VALUE;
            float max = Float.MIN_VALUE;

            for (MinMaxWritable value : values) {
                min = Math.min(min, value.getMin());
                max = Math.max(max, value.getMax());
            }

            con.write(key, new MinMaxWritable(min, max));
        }
    }

    public static class ReducerTransacaoMaiorMenorItem extends Reducer<Text, MinMaxWritable, Text, MinMaxWritable> {
        public void reduce(Text key, Iterable<MinMaxWritable> values, Context con) throws IOException, InterruptedException {
            float min = Float.MAX_VALUE;
            float max = Float.MIN_VALUE;

            for (MinMaxWritable value : values) {
                min = Math.min(min, value.getMin());
                max = Math.max(max, value.getMax());
            }

            con.write(key, new MinMaxWritable(min, max));
        }
    }
}