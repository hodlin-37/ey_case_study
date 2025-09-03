use anyhow::Result;
use chrono::NaiveDate;
use std::collections::HashMap;
use tokio_postgres::Row;

//The function to answer EY Case Study Programming Question 1
pub async fn return_ticket_count_by_team_dict(
    team_data: Vec<Row>,
    ticket_data: Vec<Row>,
) -> Result<Vec<(String, i32)>> {

    // Create a map from team_id to team_name for easy lookup
    let team_map: HashMap<i32, String> = team_data
        .iter()
        .map(|team| {
            let id: i32 = team.get("team_id");
            let name: String = team.get("team_name");
            (id, name)
        })
        .collect();

    // Mutable HashMap to store ticket counts by team name
    let mut ticket_count_by_teams: HashMap<String, i32> = HashMap::new();

    // Loop through tickets and count by team name
    for ticket in ticket_data.iter() {
        let team_id: i32 = ticket.get("team_id");
        let team_name = team_map
            .get(&team_id)
            .cloned()
            .unwrap_or_else(|| "Unknown".to_string());

        *ticket_count_by_teams.entry(team_name).or_insert(0) += 1;
    }

    // Convert HasMap to Vec of tuples for ordered and dictionary-like output
    let ticket_count_by_teams_vec: Vec<(String, i32)> = ticket_count_by_teams.into_iter().collect();

    Ok(ticket_count_by_teams_vec)
}

//The function to answer EY Case Study Programming Question 2
pub async fn return_ticket_solving_duration_dict(
    ticket_data: Vec<Row>,
) -> Result<Vec<(String, i32)>, Box<dyn std::error::Error>> {

    // Mutable HashMap to store duration counts
    let mut duration_counts: HashMap<String, i32> = HashMap::new();

    // Loop through tickets and calculate durations
    for ticket in ticket_data.iter() {
        let ticket_date: NaiveDate = ticket.get("ticket_date");
        let resolution_date: Option<NaiveDate> = ticket.try_get("resolution_date")?;

        // Calculate duration or mark as "not solved yet"
        match resolution_date {
            Some(resolution_date) => {
                let duration = (resolution_date - ticket_date).num_days() as i32;
                // Labeling duration as "X days" with helper function
                let label = format_days(duration);
                *duration_counts.entry(label).or_insert(0) += 1;
            }
            None => {
                *duration_counts.entry("not solved yet".to_string()).or_insert(0) += 1;
            }
        }
    }

    // Convert HashMap to Vec of tuples for ordered and dictionary-like output
    let mut result: Vec<(String, i32)> = duration_counts.into_iter().collect();

    // Order the result by duration, placing "not solved yet" at the end
    result.sort_by(|a, b| {
        if a.0 == "not solved yet" {
            std::cmp::Ordering::Greater
        } else if b.0 == "not solved yet" {
            std::cmp::Ordering::Less
        } else {
            // Pull the integer part of the "X days" string for comparison
            let a_num: i32 = a.0.split_whitespace().next().unwrap().parse().unwrap_or(0);
            let b_num: i32 = b.0.split_whitespace().next().unwrap().parse().unwrap_or(0);
            a_num.cmp(&b_num) // Ascending order
        }
    });

    Ok(result)
}

// Helper function to format days with correct pluralization
fn format_days(days: i32) -> String {
    if days == 1 {
        "1 day".to_string()
    } else {
        format!("{} days", days)
    }
}