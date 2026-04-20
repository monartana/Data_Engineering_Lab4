package com.example.model;


public class Trip {

    public Double duration;

    public String tripDate;

    public String startStation;

    public String endStation;


    public Trip() {}


    public Trip(Double duration, String tripDate, String startStation, String endStation) {

        this.duration = duration;

        this.tripDate = tripDate;

        this.startStation = startStation;

        this.endStation = endStation;

    }

}
