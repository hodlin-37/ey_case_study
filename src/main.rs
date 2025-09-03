mod services;
use dotenvy::dotenv;
use services::psql;
use std::env;
use tokio;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    //Load environment variables from .env file
    dotenv().ok();

    env_logger::init();

    let host = env::var("DB_HOST")?;
    let port = env::var("DB_PORT")?;
    let user = env::var("DB_USER")?;
    let password = env::var("DB_PASSWORD")?;
    let dbname = env::var("DB_NAME")?;

    //Hosting PostgreSQL connection
    let psql_client = psql::psql_connect(
        user.as_str(),
        password.as_str(),
        host.as_str(),
        port.as_str(),
        dbname.as_str(),
    )
    .await
    .expect("Failed to connect to PostgreSQL");

    //Creating tables and inserting data
    let _ = psql::create_ey_tables(&psql_client).await;
    let _ = psql::insert_ey_data(&psql_client).await;

    //Question 1: Retrieving Ticket Data
    let ticket_data = psql::psql_run_query(&psql_client, "SELECT * FROM tickets").await?;

    ticket_data.iter().for_each(|row| {
        let ticket_id: i32 = row.get("ticket_id");
        let team_id: i32 = row.get("team_id");
        let ticket_date: chrono::NaiveDate = row.get("ticket_date");
        let resolution_date: Option<chrono::NaiveDate> = row.get("resolution_date");
        let client_id: i32 = row.get("client_id");

        println!(
            "Ticket ID: {}, Team ID: {}, Ticket Date: {}, Resolution Date: {:?}, Client ID: {}",
            ticket_id, team_id, ticket_date, resolution_date, client_id
        );
    });

    //Question 2: Counting Tickets by Teams
    let team_data = psql::psql_run_query(&psql_client, "SELECT * FROM teams").await?;
    let ticket_count_by_teams_vec =
        services::ey_questions::return_ticket_count_by_team_dict(team_data, ticket_data.clone())
            .await?;

    println!("Ticket Count by Teams: {:?}", ticket_count_by_teams_vec);

    //Question 3: Calculating Ticket Solving Duration
    let ticket_solving_duration_dict =
        services::ey_questions::return_ticket_solving_duration_dict(ticket_data).await?;

    ticket_solving_duration_dict.iter().for_each(|row| {
        let duration_label = &row.0;
        let count = row.1;
        println!("Duration: {}, Count: {}", duration_label, count);
    });

    Ok(())
}