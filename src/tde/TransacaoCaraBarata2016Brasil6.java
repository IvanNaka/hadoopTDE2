package tde;

import tde.Writables.MinMaxWritable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;
import org.apache.log4j.BasicConfigurator;

import java.io.IOException;

//Transação mais cara e mais barata no Brasil em 2016
public class TransacaoCaraBarata2016Brasil6 {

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

        Job j = Job.getInstance(c, "TransacaCaraBarata2016Brasil");

        j.setJarByClass(TransacaoFlow4.class);
        j.setMapperClass(MapCaraBarata2016Brasil.class);
        j.setCombinerClass(CombinerCaraBarata2016Brasil.class);
        j.setReducerClass(ReduceCaraBarata2016Brasil.class);

        j.setMapOutputKeyClass(Text.class);
        j.setMapOutputValueClass(MinMaxWritable.class);

        j.setOutputKeyClass(Text.class);
        j.setOutputValueClass(MinMaxWritable.class);

        FileInputFormat.addInputPath(j, input);
        FileOutputFormat.setOutputPath(j, output);

        System.exit(j.waitForCompletion(true) ? 0 : 1);

    }

    public static class MapCaraBarata2016Brasil extends Mapper<LongWritable, Text, Text, FloatWritable> {

        public void map(LongWritable key, Text value, Context con)
                throws IOException, InterruptedException {
            //remove cabeçalho
            if (key.equals(new LongWritable(0))){
                return;
            }

            String linha = value.toString();
            String[] tabela = linha.split(";");
            String ano = tabela[1];
            String pais = tabela[0];
            if (pais.equals("Brazil") && ano.equals("2016")) {
                try {
                    float valor = Float.parseFloat(tabela[5]);
                    con.write(new Text("Brazil2016"), new MinMaxWritable(valor, valor));
                } catch (NumberFormatException e) {
                    System.err.println("Invalid number format: " + tabela[5]);
                }
            }
        }
    }
    public static class CombinerCaraBarata2016Brasil extends Reducer<Text, MinMaxWritable, Text, MinMaxWritable> {
        public void reduce(Text key, Iterable<MinMaxWritable> values, Context con)
                throws IOException, InterruptedException {
            float maxPreco = Float.MIN_VALUE;
            float minPreco = Float.MAX_VALUE;

            for (MinMaxWritable value : values) {
                float valorAtualMin = value.getMin();
                float valorAtualMax = value.getMax();
                if (valorAtualMin < minPreco) {
                    minPreco = valorAtualMin;
                }
                if (valorAtualMax > maxPreco) {
                    maxPreco = valorAtualMax;
                }
            }

            con.write(key, new MinMaxWritable(minPreco, maxPreco));
        }
    }
    public static class ReduceCaraBarata2016Brasil extends Reducer<Text, MinMaxWritable, Text, MinMaxWritable> {
        public void reduce(Text key, Iterable<MinMaxWritable> values, Context con)
                throws IOException, InterruptedException {
            float globalMax = Float.MIN_VALUE;
            float globalMin = Float.MAX_VALUE;

            for (MinMaxWritable value : values) {
                float valorAtualMin = value.getMin();
                float valorAtualMax = value.getMax();
                if (valorAtualMin < globalMin) {
                    globalMin = valorAtualMin;
                }
                if (valorAtualMax > globalMax) {
                    globalMax = valorAtualMax;
                }
            }

            con.write(key, new MinMaxWritable(globalMin, globalMax));
        }
    }
}
